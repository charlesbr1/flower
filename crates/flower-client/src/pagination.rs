//! Typed, leader-authoritative windows over a declared SQL query.

use std::{marker::PhantomData, sync::Arc, time::Duration};

use flower_protocol::{
    WatchHistory,
    pagination::{MAX_CURSOR_BYTES, MAX_PAGE_NUMBER, MAX_PAGE_SIZE},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::{
    CancellationToken, Credentials, FlowerClient, FlowerError, RequestOptions,
    client::Method,
    watch::{DeltaStream, Frame, WatchArgs, WatchEvent, WatchOptions},
};

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct PageVersion {
    pub revision: u64,
    pub history: WatchHistory,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct NumberedPage<T> {
    #[serde(flatten)]
    pub version: PageVersion,
    #[serde(flatten)]
    pub window: PageWindow<T>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct PageWindow<T> {
    pub rows: Vec<T>,
    pub total: u64,
    pub page_count: u64,
    pub page: u64,
    pub page_size: u32,
    pub has_previous: bool,
    pub has_next: bool,
}

impl<T> PageWindow<T> {
    fn validate(&self, size: u32, target: u64) -> Result<(), FlowerError> {
        let pages = self.total.div_ceil(u64::from(size));
        let effective = target.min(pages.max(1));
        let visible = (self.total - (effective - 1) * u64::from(size)).min(u64::from(size));
        if self.page_count != pages
            || self.page_size != size
            || self.page != effective
            || self.has_previous != (effective > 1)
            || self.has_next != (effective < pages)
            || self.rows.len() as u64 != visible
        {
            return Err(FlowerError::Decode("inconsistent numbered page".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CursorMode {
    Moving,
    Export,
}

#[derive(Debug, Deserialize)]
pub struct CursorPage<T> {
    pub rows: Vec<T>,
    pub cursor: Option<String>,
    /// An export can publish its staged bytes only after this is true.
    pub done: bool,
    #[serde(flatten)]
    pub version: PageVersion,
}

fn check_size(size: u32) -> Result<(), FlowerError> {
    if !(1..=MAX_PAGE_SIZE).contains(&size) {
        return Err(FlowerError::Unsupported(
            "page size must be in 1..=256".into(),
        ));
    }
    Ok(())
}

// A provider may change accounts during a read or a reconnect. Bind the actual bearer
// sent by this operation and check its owner again before exposing the result.
struct PageIdentity {
    source: Credentials,
    frozen: Credentials,
}

impl PageIdentity {
    fn capture(source: Option<&Credentials>) -> Option<Self> {
        let source = source?;
        let Credentials::Provider(provider) = source else {
            return None;
        };
        let frozen = provider().map_or_else(|| Credentials::from_fn(|| None), Credentials::token);
        Some(Self {
            source: source.clone(),
            frozen,
        })
    }

    fn verify(&self) -> Result<(), FlowerError> {
        if self.source.header() != self.frozen.header() {
            return Err(FlowerError::Auth("page credentials changed".into()));
        }
        Ok(())
    }
}

pub struct SqlPages<T> {
    client: FlowerClient,
    call: Value,
    marker: PhantomData<fn() -> T>,
}

impl<T> Clone for SqlPages<T> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            call: self.call.clone(),
            marker: PhantomData,
        }
    }
}

impl FlowerClient {
    pub fn sql_pages<T: DeserializeOwned>(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &impl Serialize,
    ) -> Result<SqlPages<T>, FlowerError> {
        let args = serde_json::to_value(args).map_err(|e| FlowerError::Decode(e.to_string()))?;
        Ok(SqlPages {
            client: self.clone(),
            call: json!({ "db":db, "module":module, "name":name, "args":args }),
            marker: PhantomData,
        })
    }
}

impl<T: DeserializeOwned> SqlPages<T> {
    /// Supply JSON guest credentials for this query's lifetime.
    pub fn with_credentials(mut self, credentials: Value) -> Self {
        self.call["credentials"] = credentials;
        self
    }

    fn numbered_request(&self, size: u32, number: u64) -> Result<Value, FlowerError> {
        check_size(size)?;
        if !(1..=MAX_PAGE_NUMBER).contains(&number) {
            return Err(FlowerError::Unsupported(
                "page number is outside its supported range".into(),
            ));
        }
        let mut call = self.call.clone();
        call["mode"] = "numbered".into();
        call["page_size"] = size.into();
        call["page"] = number.into();
        Ok(call)
    }

    async fn read<R: DeserializeOwned>(
        &self,
        call: &Value,
        options: &RequestOptions,
    ) -> Result<R, FlowerError> {
        if options.at_least.is_some() {
            return Err(FlowerError::Unsupported(
                "SQL pages do not carry a causal log position".into(),
            ));
        }
        let identity = PageIdentity::capture(
            options
                .credentials
                .as_ref()
                .or(self.client.credentials.as_ref()),
        );
        let mut options = options.clone();
        if let Some(owner) = &identity {
            options.credentials = Some(owner.frozen.clone());
        }
        let bytes = self
            .client
            .send(Method::Post, "/v1/page", Some(call), &options)
            .await?;
        if let Some(owner) = identity {
            owner.verify()?;
        }
        // Row values follow Flower's binary64 contract. Keep protocol counters
        // (including the revision) out of the application-number decoder.
        #[derive(Deserialize)]
        struct WirePage<'a> {
            #[serde(borrow)]
            rows: &'a serde_json::value::RawValue,
            #[serde(flatten)]
            metadata: serde_json::Map<String, Value>,
        }
        let raw: WirePage =
            serde_json::from_slice(&bytes).map_err(|e| FlowerError::Decode(e.to_string()))?;
        let rows = flower_protocol::json::application_json(raw.rows.get().as_bytes())
            .map_err(FlowerError::Decode)?;
        let mut metadata = raw.metadata;
        metadata.insert("rows".into(), rows);
        serde_json::from_value(Value::Object(metadata))
            .map_err(|e| FlowerError::Decode(e.to_string()))
    }

    pub async fn numbered(
        &self,
        size: u32,
        number: u64,
        options: &RequestOptions,
    ) -> Result<NumberedPage<T>, FlowerError> {
        let result: NumberedPage<T> = self
            .read(&self.numbered_request(size, number)?, options)
            .await?;
        result
            .version
            .history
            .validate()
            .map_err(FlowerError::Decode)?;
        result.window.validate(size, number)?;
        Ok(result)
    }

    pub async fn after(
        &self,
        mode: CursorMode,
        size: u32,
        cursor: Option<&str>,
        options: &RequestOptions,
    ) -> Result<CursorPage<T>, FlowerError> {
        check_size(size)?;
        if cursor.is_some_and(|s| s.is_empty() || s.len() > MAX_CURSOR_BYTES) {
            return Err(FlowerError::Unsupported("invalid cursor length".into()));
        }
        let mut call = self.call.clone();
        call["mode"] = match mode {
            CursorMode::Moving => "moving",
            CursorMode::Export => "export",
        }
        .into();
        call["page_size"] = size.into();
        if let Some(cursor) = cursor {
            call["cursor"] = cursor.into();
        }
        let result: CursorPage<T> = self.read(&call, options).await?;
        result
            .version
            .history
            .validate()
            .map_err(FlowerError::Decode)?;
        if result.rows.len() > size as usize
            || result.done != result.cursor.is_none()
            || result.cursor.as_ref().is_some_and(String::is_empty)
            || (!result.done && result.rows.is_empty())
        {
            return Err(FlowerError::Decode("inconsistent cursor page".into()));
        }
        Ok(result)
    }

    pub fn watch(
        &self,
        size: u32,
        number: u64,
        mut options: WatchOptions,
    ) -> Result<PageWatch<T>, FlowerError> {
        self.numbered_request(size, number)?;
        let identity = PageIdentity::capture(
            options
                .credentials
                .as_ref()
                .or(self.client.credentials.as_ref()),
        );
        if let Some(owner) = &identity {
            options.credentials = Some(owner.frozen.clone());
        }
        Ok(PageWatch {
            identity,
            query: self.clone(),
            size,
            target: number,
            options,
            stream: None,
            seen: None,
            delay: Duration::ZERO,
            sync: true,
            closed: false,
        })
    }
}

#[derive(Debug)]
pub enum PageState<T> {
    Synchronizing,
    Live(NumberedPage<T>),
    Offline(FlowerError),
    Denied(FlowerError),
    Failed(FlowerError),
    Closed,
}

/// A pull-driven watch. Navigation requires exclusive access and drops the previous connection
/// and its patch baseline before the next poll. Dropping this handle cancels the subscription.
pub struct PageWatch<T> {
    identity: Option<PageIdentity>,
    query: SqlPages<T>,
    size: u32,
    target: u64,
    options: WatchOptions,
    stream: Option<DeltaStream>,
    seen: Option<PageVersion>,
    delay: Duration,
    sync: bool,
    closed: bool,
}

impl<T: DeserializeOwned> PageWatch<T> {
    pub fn go_to(&mut self, number: u64) -> Result<(), FlowerError> {
        self.query.numbered_request(self.size, number)?;
        self.target = number;
        self.stream = None;
        self.delay = Duration::ZERO;
        self.sync = true;
        Ok(())
    }

    pub fn resize(&mut self, size: u32) -> Result<(), FlowerError> {
        check_size(size)?;
        self.size = size;
        self.go_to(1)
    }

    pub fn cancel(&mut self) {
        self.stream = None;
        self.closed = true;
    }

    /// An unavailable authority or a broken stream clears the live state before reconnect.
    pub async fn next(&mut self) -> PageState<T> {
        if self.closed {
            return PageState::Closed;
        }
        if let Some(owner) = &self.identity
            && let Err(error) = owner.verify()
        {
            self.cancel();
            return PageState::Denied(error);
        }
        if self.sync {
            self.sync = false;
            return PageState::Synchronizing;
        }
        let cancel = self.options.cancel.clone().unwrap_or_default();
        let reply = tokio::select! {
            biased;
            () = cancel.cancelled() => Err(FlowerError::Cancelled),
            item = self.read_window() => item,
        };
        if let Some(owner) = &self.identity
            && let Err(error) = owner.verify()
        {
            self.cancel();
            return PageState::Denied(error);
        }
        match reply {
            Ok(None) => PageState::Synchronizing,
            Ok(Some(page)) => {
                self.delay = Duration::ZERO;
                PageState::Live(page)
            }
            Err(error) => {
                self.stream = None;
                if error.is_auth()
                    || error
                        .problem()
                        .is_some_and(|p| p.status == 401 || p.status == 403)
                    || error.code() == Some("watch_scope_changed")
                {
                    self.closed = true;
                    PageState::Denied(error)
                } else if error.is_transient() {
                    self.delay =
                        (self.delay * 2).clamp(Duration::from_millis(250), Duration::from_secs(10));
                    PageState::Offline(error)
                } else {
                    self.closed = true;
                    if matches!(error, FlowerError::Cancelled) {
                        PageState::Closed
                    } else {
                        PageState::Failed(error)
                    }
                }
            }
        }
    }

    async fn read_window(&mut self) -> Result<Option<NumberedPage<T>>, FlowerError> {
        if self.stream.is_none() {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            let call = self.query.numbered_request(self.size, self.target)?;
            let stream = self
                .query
                .client
                .open_delta_stream(
                    self.query.call["db"].as_str().unwrap(),
                    self.query.call["module"].as_str().unwrap(),
                    self.query.call["name"].as_str().unwrap(),
                    Arc::new(WatchArgs::Page(call)),
                    &self.options,
                    0,
                )
                .await?;
            self.stream = Some(stream);
        }
        let stream = self.stream.as_mut().expect("connected above");
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(45), stream.next_frame())
                .await
                .map_err(|_| FlowerError::Timeout)?
                .ok_or_else(|| FlowerError::Transport("page watch disconnected".into()))?;
            let event = match frame {
                Frame::Event(event) => event,
                Frame::Resynchronizing => return Ok(None),
                Frame::Activity => continue,
            };
            let (revision, value) = match event? {
                WatchEvent::Snapshot { revision, value }
                | WatchEvent::Reset { revision, value } => (revision, value),
            };
            let history = stream
                .history()
                .cloned()
                .ok_or_else(|| FlowerError::Decode("page watch omitted history".into()))?;
            history.validate().map_err(FlowerError::Decode)?;
            if self
                .seen
                .as_ref()
                .is_some_and(|v| v.history == history && revision < v.revision)
            {
                return Err(FlowerError::Transport(
                    "page revision moved backward".into(),
                ));
            }
            let window: PageWindow<T> =
                serde_json::from_value(value).map_err(|e| FlowerError::Decode(e.to_string()))?;
            window.validate(self.size, self.target)?;
            let version = PageVersion { history, revision };
            self.seen = Some(version.clone());
            if window.page != self.target {
                self.target = window.page;
                self.stream = None;
            }
            return Ok(Some(NumberedPage { window, version }));
        }
    }
}

/// A sink stages one attempt at a time. Publish must make all staged rows visible atomically.
pub trait ExportSink<T> {
    type Error: From<FlowerError>;
    /// Start a new staging area or recover a checkpoint and truncate its unconfirmed suffix.
    fn begin(&mut self) -> Result<Option<String>, Self::Error>;
    /// Durably append this page and its continuation (if any).
    fn append(&mut self, page: &CursorPage<T>) -> Result<(), Self::Error>;
    fn publish(&mut self) -> Result<(), Self::Error>;
    fn discard(&mut self) -> Result<(), Self::Error>;
}

impl<T: DeserializeOwned> SqlPages<T> {
    /// Reopen on expired or invalidated attempts, with bounded backoff and cancellation.
    /// A transient read failure leaves the last durable checkpoint available for process recovery.
    pub async fn export<S: ExportSink<T>>(
        &self,
        size: u32,
        max_attempts: u32,
        cancel: &CancellationToken,
        sink: &mut S,
    ) -> Result<PageVersion, S::Error> {
        check_size(size)?;
        if !(1..=100).contains(&max_attempts) {
            return Err(
                FlowerError::Unsupported("export attempt limit must be in 1..=100".into()).into(),
            );
        }
        let identity = PageIdentity::capture(self.client.credentials.as_ref());
        let mut options = RequestOptions::retrying().cancel(cancel.clone());
        if let Some(owner) = &identity {
            options.credentials = Some(owner.frozen.clone());
        }
        for attempt in 1..=max_attempts {
            if cancel.is_cancelled() {
                return Err(FlowerError::Cancelled.into());
            }
            let mut cursor = sink.begin()?;
            let mut opened: Option<PageVersion> = None;
            loop {
                if let Some(owner) = &identity
                    && let Err(error) = owner.verify()
                {
                    sink.discard()?;
                    return Err(error.into());
                }
                match self
                    .after(CursorMode::Export, size, cursor.as_deref(), &options)
                    .await
                {
                    Ok(page) => {
                        if let Some(owner) = &identity
                            && let Err(error) = owner.verify()
                        {
                            sink.discard()?;
                            return Err(error.into());
                        }
                        if cancel.is_cancelled() {
                            return Err(FlowerError::Cancelled.into());
                        }
                        if opened
                            .as_ref()
                            .is_some_and(|version| *version != page.version)
                        {
                            sink.discard()?;
                            return Err(FlowerError::Decode(
                                "export reference revision changed".into(),
                            )
                            .into());
                        }
                        opened.get_or_insert_with(|| page.version.clone());
                        sink.append(&page)?;
                        if page.done {
                            if cancel.is_cancelled() {
                                return Err(FlowerError::Cancelled.into());
                            }
                            if let Some(owner) = &identity
                                && let Err(error) = owner.verify()
                            {
                                sink.discard()?;
                                return Err(error.into());
                            }
                            sink.publish()?;
                            return Ok(page.version);
                        }
                        cursor = page.cursor;
                    }
                    Err(error)
                        if matches!(error.code(), Some("cursor_restart" | "cursor_expired")) =>
                    {
                        sink.discard()?;
                        if attempt == max_attempts {
                            return Err(error.into());
                        }
                        break;
                    }
                    Err(error) => {
                        if !error.is_transient() && !matches!(error, FlowerError::Cancelled) {
                            sink.discard()?;
                        }
                        return Err(error.into());
                    }
                }
            }
            let delay = Duration::from_millis(100 << (attempt - 1).min(4));
            tokio::select! { biased; ()=cancel.cancelled()=>return Err(FlowerError::Cancelled.into()), ()=tokio::time::sleep(delay)=>{} }
        }
        unreachable!("bounded attempts return their final outcome")
    }
}
