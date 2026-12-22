//! One pull per page, including over SSE. A live subscription retains
//! only a bounded request, cursor and coalescing wake bit. No reader,
//! database snapshot or page queue survives a network wait.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response, Sse, sse::Event};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as BASE64};
use flower_cluster::{
    admission::{Class, input_bytes},
    node::{Node, NodeError},
};
use flower_crypto::aead;
use flower_engine::engine::{
    CallOptions,
    projection::{Cursor, Route},
};
use flower_protocol::projection::{Page, Reply, Request, Reset, VERSION};
use flower_sdk::Value;
use tokio::sync::{Semaphore, watch};
use zeroize::Zeroizing;

use crate::api::{ApiError, AppState};
use crate::telemetry::TimedJson;

pub(crate) const PATH: &str = "/v1/projection";
pub(crate) const BODY_LIMIT: usize = 32 << 10;
const MAX_CURSOR: usize = 8192;
const REFRESH: Duration = Duration::from_secs(15);

pub struct Service {
    key: Zeroizing<[u8; 32]>,
    streams: Arc<Semaphore>,
}

impl Service {
    pub fn new(key: [u8; 32]) -> Self {
        Self {
            key: Zeroizing::new(key),
            streams: Arc::new(Semaphore::new(128)),
        }
    }

    fn open(&self, cursor: &str) -> Option<Cursor> {
        if cursor.len() > MAX_CURSOR {
            return None;
        }
        let bytes = BASE64.decode(cursor).ok()?;
        let (VERSION, payload) = aead::open(&self.key, &bytes).ok()? else {
            return None;
        };
        postcard::from_bytes(&payload).ok()
    }

    fn seal(&self, cursor: &Cursor) -> Result<String, NodeError> {
        let bytes = postcard::to_allocvec(cursor).expect("serializable projection cursor");
        let sealed = aead::seal(&self.key, VERSION, &aead::random_nonce(), &bytes)
            .map_err(|e| NodeError::Fatal(e.to_string()))?;
        Ok(BASE64.encode(sealed))
    }
}

#[derive(Default)]
pub(crate) struct Listeners {
    buckets: Mutex<HashMap<Route, watch::Sender<()>>>,
}

impl Listeners {
    pub(crate) fn wake(&self, node: &Node, db: &[u8], revision: u64) {
        let buckets = self.buckets.lock().unwrap_or_else(PoisonError::into_inner);
        if buckets.is_empty() {
            return;
        }
        if !node.reader().projection_routes(db, revision, |route| {
            if let Some(tx) = buckets.get(&route) {
                tx.send_replace(());
            }
        }) {
            for tx in buckets.values() {
                tx.send_replace(());
            }
        }
    }

    pub(crate) fn close(&self) {
        self.buckets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    fn subscribe(&self, route: Route) -> watch::Receiver<()> {
        self.buckets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(route)
            .or_insert_with(|| watch::channel(()).0)
            .subscribe()
    }
}

struct Subscription {
    listeners: Arc<Listeners>,
    route: Route,
    wake: Option<watch::Receiver<()>>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut buckets = self
            .listeners
            .buckets
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.wake.take();
        if buckets
            .get(&self.route)
            .is_some_and(|tx| tx.receiver_count() == 0)
        {
            buckets.remove(&self.route);
        }
    }
}

struct Call {
    node: Arc<Node>,
    service: Arc<Service>,
    request: Request,
    args: Value,
    options: CallOptions,
}

impl Call {
    async fn page(
        self: &Arc<Self>,
        base: Option<String>,
        class: Class,
    ) -> Result<(Reply, Option<Route>), ApiError> {
        let node = &self.node;
        let call = &self.request.call;
        let db = call.db.as_bytes();
        // A live refresh already holds its inputs under the stream cap.
        let bytes = if class == Class::Refresh {
            0
        } else {
            db.len()
                + call.module.len()
                + call.name.len()
                + base.as_ref().map_or(0, String::len)
                + input_bytes(&self.args)
                + self.options.credentials.as_ref().map_or(0, input_bytes)
                + self.options.principal.as_ref().map_or(0, |p| {
                    p.subject.len()
                        + p.tenant.as_ref().map_or(0, String::len)
                        + p.claims.as_ref().map_or(0, input_bytes)
                })
        };
        let permit = node
            .admission()
            .acquire(class, db, bytes)
            .await
            .map_err(|e| ApiError::node(e.into()))?;
        if node.incarnation() == 0 {
            node.establish_incarnation().await.map_err(ApiError::node)?;
        }
        node.read_barrier().await.map_err(ApiError::node)?;
        let call = self.clone();
        node.with_reader(move |reader| {
            let _permit = permit;
            let cursor = match &base {
                Some(token) => match call.service.open(token) {
                    Some(cursor) => Some(cursor),
                    None => return Ok((Reset::Invalid.into(), None)),
                },
                None => None,
            };
            let view = reader.view().map_err(NodeError::failure)?;
            let result = view
                .projection(
                    &call.node.group().to_string(),
                    &call.request,
                    &call.args,
                    &call.options,
                    cursor,
                )
                .map_err(NodeError::failure)?;
            drop(view);
            let batch = match result {
                Ok(batch) => batch,
                Err(reason) => return Ok((reason.into(), None)),
            };
            let cursor = call.service.seal(&batch.cursor)?;
            if cursor.len() > MAX_CURSOR {
                return Ok((Reset::Retry.into(), None));
            }
            let page = Page {
                version: VERSION,
                kind: batch.kind,
                base,
                cursor,
                revision: flower_protocol::Revision(batch.revision),
                complete: batch.complete,
                changes: batch.changes,
                examined: batch.examined,
            };
            Ok((Reply::Page(page), Some(batch.route)))
        })
        .await
        .map_err(ApiError::node)
    }
}

struct Feed {
    call: Arc<Call>,
    subscription: Subscription,
    cursor: String,
    wait: bool,
}

impl Feed {
    async fn next(mut self) -> Option<(Event, Option<Self>)> {
        if self.wait
            && matches!(
                tokio::time::timeout(REFRESH, self.subscription.wake.as_mut()?.changed()).await,
                Ok(Err(_))
            )
        {
            return None;
        }
        let reply = match self
            .call
            .page(Some(std::mem::take(&mut self.cursor)), Class::Refresh)
            .await
        {
            Ok((reply, _)) => reply,
            Err(error) => {
                let status = error.into_response().status().as_u16();
                let event = Event::default()
                    .event("error")
                    .json_data(serde_json::json!({"version":VERSION,"status":status}))
                    .ok()?;
                return Some((event, None));
            }
        };
        let event = Event::default()
            .event("projection")
            .json_data(&reply)
            .ok()?;
        let Reply::Page(page) = reply else {
            return Some((event, None));
        };
        self.cursor = page.cursor;
        self.wait = page.complete;
        Some((event, Some(self)))
    }
}

pub(crate) async fn post(
    State(state): State<AppState>,
    headers: HeaderMap,
    TimedJson(mut request): TimedJson<Request>,
) -> Result<Response, ApiError> {
    use futures_util::stream::{self, StreamExt};

    let service = state
        .projections
        .clone()
        .ok_or_else(|| ApiError::Unavailable("projections disabled".into()))?;
    request
        .page_limit()
        .map_err(|msg| ApiError::BadRequest(msg.into()))?;
    if request.live && headers.contains_key(crate::forward::FORWARDED_BY) {
        return Err(ApiError::Unavailable(
            "subscribe on a member hosting this group".into(),
        ));
    }
    let base = request.cursor.take();
    let mut options = state.trust(&headers).call_options(
        request.call.principal.take().as_ref(),
        None,
        request.call.credentials.take().as_ref(),
    )?;
    let args = flower_protocol::json::from_json(&request.call.args.take())
        .map_err(ApiError::BadRequest)?;
    let live = request.live;
    if live {
        options.deadline = None;
    }
    let call = Arc::new(Call {
        node: state.node,
        service,
        request,
        args,
        options,
    });
    if !live {
        return Ok(Json(call.page(base, Class::Query).await?.0).into_response());
    }
    let permit = call
        .service
        .streams
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::Overloaded {
            message: "projection stream limit".into(),
            retry_after_ms: 1000,
        })?;
    let (first, route) = call.page(base, Class::Query).await?;
    let event = Event::default()
        .event("projection")
        .json_data(&first)
        .map_err(|e| ApiError::Fatal(e.to_string()))?;
    let feed = if let (Reply::Page(page), Some(route)) = (first, route) {
        let listeners = state.hub.projections.get_or_init(Arc::default).clone();
        let subscription = Subscription {
            wake: Some(listeners.subscribe(route)),
            listeners,
            route,
            _permit: permit,
        };
        // Register before checking for a write racing the first read.
        let db = call.request.call.db.clone();
        let at = call
            .node
            .with_reader(move |r| r.revision(db.as_bytes()).map_err(NodeError::failure))
            .await
            .map_err(ApiError::node)?;
        Some(Feed {
            call,
            subscription,
            cursor: page.cursor,
            wait: page.complete && at == page.revision.0,
        })
    } else {
        None
    };
    let rest = stream::unfold(feed, |feed| async move { feed?.next().await });
    let events = stream::iter([event])
        .chain(rest)
        .map(Ok::<_, std::convert::Infallible>);
    Ok(Sse::new(events).into_response())
}
