//! An unfenced replica-local declaration is deliberately paginated here.
//! The tests use real HTTP streams and a three-voter group with cuttable links.
use super::Cluster;
use flower_cluster::statemachine::RuntimeFactory;
use flower_engine::runtime::{NativeRuntime, Runtime};
use flower_sdk::{ReadCtx, SqlBudget, SqlQuery, Value, prelude::*};
use serde_json::{Value as Json, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(FlowerType)]
pub struct Item {
    pub priority: u32,
    pub label: String,
}

#[collection(name = "items", key = String, value = Item,
    index(name = "by_priority", fields(priority), ranked))]
pub struct Items;

static ORDER: SqlQuery<(), Item> = SqlQuery::new(
    "order_by_priority",
    "SELECT priority, label FROM items ORDER BY priority, _key LIMIT 100",
    SqlBudget::new(100, 1_000_000, 1_000_000),
);

struct ReadGate {
    pinned: tokio::sync::oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}
static READ_GATE: Mutex<Option<ReadGate>> = Mutex::new(None);

#[query(http, consistency = replica_local)]
fn window(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Item>> {
    let rows = ORDER.page(ctx, &())?;
    let gate = READ_GATE.lock().unwrap().take();
    if let Some(gate) = gate {
        let _ = gate.pinned.send(());
        gate.release
            .recv_timeout(Duration::from_secs(8))
            .expect("test released read");
    }
    Ok(rows)
}

#[query(http)]
fn timed(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Item>> {
    let _now = ctx.now()?;
    ORDER.page(ctx, &())
}

#[mutation(http)]
fn put(ctx: &mut MutationCtx<'_, '_>, id: String, priority: u32, label: String) -> Result<()> {
    Items::set(ctx, &id, &Item { priority, label })
}

static APP: App = App::new(&[&Items, &ORDER, &WINDOW, &TIMED, &PUT]);

struct Factory;
impl RuntimeFactory for Factory {
    fn build(
        &self,
        _: &[u8],
        _: &str,
        _: &[u8],
        _: &Value,
    ) -> std::result::Result<Box<dyn Runtime>, String> {
        Ok(Box::new(NativeRuntime::new(&APP)))
    }
}

async fn write(http: &reqwest::Client, base: &str, id: &str, priority: u32, label: &str) -> u64 {
    let response: Json = http
        .post(format!("{base}/v1/mutate"))
        .json(&json!({
            "db":"db","module":"app","name":"put","args":{"id":id,"priority":priority,"label":label}
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(response["ok"], true, "{response}");
    response["revision"].as_u64().unwrap()
}

struct Stream {
    response: reqwest::Response,
    pending: Vec<u8>,
}
impl Stream {
    async fn frame(&mut self) -> (String, Json) {
        tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                if let Some(end) = self.pending.windows(2).position(|w| w == b"\n\n") {
                    let bytes: Vec<_> = self.pending.drain(..end + 2).collect();
                    let text = std::str::from_utf8(&bytes).unwrap();
                    if let Some(event) = text.lines().find_map(|s| s.strip_prefix("event: ")) {
                        let data = text.lines().find_map(|s| s.strip_prefix("data: ")).unwrap();
                        return (event.into(), serde_json::from_str(data).unwrap());
                    }
                } else {
                    self.pending.extend(
                        self.response
                            .chunk()
                            .await
                            .unwrap()
                            .expect("frame before end"),
                    );
                }
            }
        })
        .await
        .expect("watch produced a frame")
    }
}

fn watch(http: &reqwest::Client, base: &str, size: u32) -> reqwest::RequestBuilder {
    http.post(format!("{base}/v1/watch-page")).json(&json!({
        "db":"db","module":"app","name":"window","args":{},
        "mode":"numbered", "page":1,"page_size":size,"watch_envelope":2
    }))
}

async fn open(request: reqwest::RequestBuilder) -> Stream {
    let response = request.send().await.unwrap();
    let status = response.status();
    if !status.is_success() {
        panic!("watch open: {status} {}", response.text().await.unwrap());
    }
    Stream {
        response,
        pending: Vec::new(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pages_recover_the_registration_gap_and_end_on_loss_of_authority() {
    let cluster = Cluster::start_with(Arc::new(Factory)).await;
    let leader = cluster.leader().await;
    let follower = cluster.follower().await;
    assert_ne!(
        cluster.nodes[leader].establish_incarnation().await.unwrap(),
        0
    );
    let follower_url = &cluster.bases[follower];
    let manifest = NativeRuntime::new(&APP).manifest().unwrap();
    let deployment = cluster.nodes[leader]
        .deploy(b"db", "app", [27; 32], b"", &manifest)
        .await
        .unwrap();
    assert!(
        matches!(
            deployment.outcome,
            flower_cluster::types::ResponseOutcome::Value(_)
        ),
        "{deployment:?}"
    );
    let http = reqwest::Client::new();
    write(&http, &cluster.bases[leader], "b", 1, "behind").await;
    let initial = write(&http, &cluster.bases[leader], "a", 0, "opening").await;
    // A clamped request immediately retires its sender. Hold the HTTP body
    // unpolled to model a transport that has no window to accept the frame.
    let isolated = flower_server::api::AppState::new(cluster.nodes[follower].clone());
    let charged = isolated.hub.clone();
    use tower::ServiceExt as _;
    let held = flower_server::api::router(isolated)
        .oneshot(
            axum::http::Request::post("/v1/watch-page")
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    json!({
                        "db":"db","module":"app","name":"window","args":{},
                        "mode":"numbered","page_size":25,"page":100
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(held.status(), 200);
    assert!(charged.reserved_bytes() >= flower_protocol::pagination::MAX_PAGE_BYTES);
    drop(held);
    assert_eq!(charged.reserved_bytes(), 0);
    let mut existing = open(watch(&http, follower_url, 1)).await;
    assert_eq!(existing.frame().await.1["revision"], initial);

    // Keep the new opening view pinned until a different subscriber proves that
    // this same follower's pump processed the last relevant commit in the gap.
    let (pinned, reached) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    *READ_GATE.lock().unwrap() = Some(ReadGate {
        pinned,
        release: wait,
    });
    let joining = tokio::spawn(open(watch(&http, follower_url, 2)));
    tokio::time::timeout(Duration::from_secs(8), reached)
        .await
        .unwrap()
        .unwrap();
    let updated = write(&http, &cluster.bases[leader], "a", 0, "after-open").await;
    assert_eq!(existing.frame().await.1["revision"], updated);
    release.send(()).unwrap();
    let mut joined = joining.await.unwrap();
    assert_eq!(joined.frame().await.1["revision"], initial);
    let next = joined.frame().await.1;
    assert_eq!(next["revision"], updated);
    assert_eq!(next["value"]["rows"][0]["label"], "after-open");

    // An export observing the clock cannot prove stable projected output.
    let invalid = http
        .post(format!("{follower_url}/v1/page"))
        .json(&json!({
            "db":"db","module":"app","name":"timed","args":{},"mode":"export","page_size":1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(invalid.status(), 422);
    assert_eq!(
        invalid.json::<Json>().await.unwrap()["code"],
        "page_unsupported"
    );

    drop(joined);
    let read = |base: &str, cursor: Option<&str>| {
        http.post(format!("{base}/v1/page")).json(&json!({
            "db":"db","module":"app","name":"window","args":{},
            "mode":"export", "page_size":1, "cursor":cursor
        }))
    };
    let opening: Json = read(follower_url, None)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let cursor = opening["cursor"].as_str().expect("two-row export");
    for _ in 0..2 {
        let reply: Json = read(&cluster.bases[leader], Some(cursor))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(reply["done"], true, "{reply}");
        assert_eq!(reply["rows"][0]["label"], "behind");
        assert_eq!(reply["revision"], updated);
    }
    let mut changes = tokio::task::JoinSet::new();
    for n in 0..8 {
        let client = http.clone();
        let base = cluster.bases[leader].clone();
        changes
            .spawn(async move { write(&client, &base, "b", 1, &format!("offscreen-{n}")).await });
    }
    while let Some(written) = changes.join_next().await {
        written.unwrap();
    }
    let refused = read(follower_url, Some(cursor)).send().await.unwrap();
    assert_eq!(refused.status(), 409);
    assert_eq!(
        refused.json::<Json>().await.unwrap()["code"],
        "cursor_restart"
    );
    let last = write(&http, &cluster.bases[leader], "a", 0, "last-in-burst").await;
    assert_eq!(existing.frame().await.1["revision"], last);

    let cut = cluster.nodes[follower].id();
    for node in &cluster.nodes {
        if node.id() != cut {
            cluster.registry.block(cut, node.id());
            cluster.registry.block(node.id(), cut);
        }
    }
    let final_revision = write(&http, &cluster.bases[leader], "a", 0, "during-isolation").await;
    assert_eq!(existing.frame().await.0, "error");
    let refused = watch(&http, follower_url, 2).send().await.unwrap();
    assert_eq!(refused.status(), 503);
    cluster.registry.heal();
    cluster.leader().await;
    let mut resumed = open(watch(&http, follower_url, 2)).await;
    let recovered = resumed.frame().await.1;
    assert_eq!(recovered["revision"], final_revision);
    assert_eq!(recovered["value"]["rows"][0]["label"], "during-isolation");

    // Placement writes can leave the database's business revision unchanged.
    let serving = &cluster.nodes[cluster.leader().await];
    use flower_engine::placement::PlacementCommand;
    for command in [
        PlacementCommand::Create {
            epoch: 1,
            op: "owner".into(),
        },
        PlacementCommand::Freeze {
            epoch: 1,
            op: "move".into(),
        },
    ] {
        serving.place(b"db", command).await.unwrap().unwrap();
    }
    let (kind, refusal) = resumed.frame().await;
    assert_eq!(kind, "error");
    assert_eq!(refusal["code"], flower_engine::placement::PARTITION_MOVING);
}
