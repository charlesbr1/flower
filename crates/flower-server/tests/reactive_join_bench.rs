//! Release benchmark for named FK joins, the equivalent indexed Rust query,
//! ordinary calls and real subscriptions. See scripts/bench-reactive-joins.py.
extern crate alloc;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use flower_cluster::{
    network::{InProcessFactory, Registry},
    node::Node,
    statemachine::RuntimeFactory,
    types::ResponseOutcome,
};
use flower_engine::{
    engine::{CallOptions, Engine, MutationOptions},
    runtime::{NativeRuntime, Runtime},
    storage::GroupStore,
};
use flower_sdk::Value;
use flower_server::watch::{Hub, HubMessage};
use serde_json::json;
use tokio::sync::{mpsc, watch};

#[flower_sdk::application]
mod app {
    use flower_sdk::{
        SqlBudget, SqlQuery,
        access::{Operand, Policy, Rule},
        prelude::*,
    };
    use std::{cell::Cell, collections::HashMap};

    thread_local! { pub static PROBES: Cell<usize> = const { Cell::new(0) }; }

    #[derive(FlowerType)]
    pub struct Project {
        pub name: String,
        pub visible: bool,
    }

    fn visibility() -> Policy {
        Policy::new()
            .read(Operand::row(&["visible"]).eq(Operand::literal(true)))
            .write(Rule::allow())
    }

    #[collection(name = "projects", key = String, value = Project, access = visibility)]
    pub struct Projects;

    #[derive(FlowerType)]
    pub struct Task {
        pub title: String,
        pub project: String,
        pub owner: String,
    }

    #[collection(name = "tasks", key = String, value = Task,
        index(name = "by_owner", fields(owner), types(String)),
        index(name = "by_project", fields(project), types(String)),
        reference(target = Projects, fields(project), on_delete = cascade))]
    pub struct Tasks;

    #[derive(FlowerType)]
    pub struct Filter {
        pub owner: String,
    }
    #[derive(FlowerType)]
    pub struct Title {
        pub title: String,
    }
    #[derive(FlowerType)]
    pub struct Joined {
        pub task_title: String,
        pub project_name: Omittable<String>,
    }
    #[component]
    static MONO_PLAN: SqlQuery<Filter, Title> = SqlQuery::new(
        "mono",
        "SELECT title FROM tasks WHERE owner = :owner ORDER BY _key LIMIT 100",
        SqlBudget::new(100, 1_000_000, 1_000_000),
    )
    .require_index();
    #[component]
    static INNER: SqlQuery<Filter, Joined> = SqlQuery::new(
        "inner_tasks",
        "SELECT t.title AS task_title, p.name AS project_name
         FROM tasks AS t INNER JOIN projects AS p ON t.project = p._key
         WHERE t.owner = :owner ORDER BY t._key LIMIT 100",
        SqlBudget::new(200, 1_000_000, 1_000_000),
    )
    .require_index();

    #[query(http)]
    fn point(ctx: &mut QueryCtx<'_, '_>, key: String) -> Result<Option<Project>> {
        Projects::get(ctx, &key)
    }
    #[query(http)]
    fn mono(ctx: &mut QueryCtx<'_, '_>, owner: String) -> Result<Vec<Title>> {
        MONO_PLAN.run(ctx, &Filter { owner })
    }
    #[query(http)]
    fn joined(ctx: &mut QueryCtx<'_, '_>, owner: String, view: u32) -> Result<Vec<Joined>> {
        // Independent views with the same dependencies and result.
        let _ = view;
        INNER.run(ctx, &Filter { owner })
    }
    #[query(http)]
    fn manual(ctx: &mut QueryCtx<'_, '_>, owner: String, view: u32) -> Result<Vec<Joined>> {
        let _ = view;
        let tasks = Tasks::BY_OWNER.prefix((owner,)).page(ctx, 100)?;
        let mut parents = HashMap::new();
        let mut rows = Vec::with_capacity(tasks.rows.len());
        // The entire owner bucket has exactly 100 entries in the fixture.
        // Equal index values are delivered in ascending primary-key order.
        for task in tasks.rows {
            let key = task.value.project;
            use std::collections::hash_map::Entry;
            let parent = match parents.entry(key) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let parent = Projects::get(ctx, entry.key())?;
                    entry.insert(parent)
                }
            };
            if let Some(parent) = parent {
                rows.push(Joined {
                    task_title: task.value.title,
                    project_name: Omittable::Present(parent.name.clone()),
                });
            }
        }
        PROBES.set(parents.len());
        Ok(rows)
    }

    #[mutation(http)]
    fn write_project(ctx: &mut MutationCtx<'_, '_>, key: String, name: String) -> Result<()> {
        Projects::set(
            ctx,
            &key,
            &Project {
                name,
                visible: true,
            },
        )
    }

    #[mutation(http)]
    fn seed_projects(ctx: &mut MutationCtx<'_, '_>, start: u32, count: u32) -> Result<()> {
        for i in start..start + count {
            let key = format!("p{i:05}");
            Projects::set(
                ctx,
                &key,
                &Project {
                    name: key.clone(),
                    visible: true,
                },
            )?;
        }
        Ok(())
    }

    #[mutation(http)]
    fn seed_tasks(ctx: &mut MutationCtx<'_, '_>, parents: u32) -> Result<()> {
        for i in 0..200 {
            let key = format!("t{i:05}");
            Tasks::set(
                ctx,
                &key,
                &Task {
                    title: key.clone(),
                    project: format!("p{:05}", i % parents),
                    owner: if i < 100 { "ada" } else { "bob" }.into(),
                },
            )?;
        }
        Ok(())
    }
}

fn args(value: serde_json::Value) -> Value {
    flower_engine::json::parse_value(&serde_json::to_vec(&value).unwrap()).unwrap()
}

fn numeric(name: &str, fallback: usize) -> usize {
    std::env::var(name).map_or(fallback, |v| v.parse().unwrap())
}

fn plan() -> String {
    std::env::var("FLOWER_JOIN_METHOD").unwrap_or_else(|_| "manual".to_string())
}

fn manifest(joins: bool) -> Value {
    let mut manifest = NativeRuntime::new(&app::APP).manifest().unwrap();
    // Exactly the same harness builds at the unmodified upstream revision.
    // The historical application has no join in its deployed catalog.
    if !joins {
        let Value::Object(root) = &mut manifest else {
            unreachable!()
        };
        let Value::Array(sql) = root.get_mut("sql").unwrap() else {
            unreachable!()
        };
        sql.retain(|entry| entry.as_object().unwrap()["name"] != Value::from("inner_tasks"));
    }
    manifest
}

fn raw(case: &str, samples: &[u64], extra: serde_json::Value) {
    println!(
        "FLOWER_SAMPLE {}",
        json!({ "case": case, "ns": samples, "extra": extra })
    );
}
fn nanos(start: Instant) -> u64 {
    start.elapsed().as_nanos().try_into().unwrap()
}

fn measure(mut call: impl FnMut(), n: usize) -> Vec<u64> {
    for _ in 0..8 {
        call();
    }
    (0..n)
        .map(|_| {
            let start = Instant::now();
            call();
            nanos(start)
        })
        .collect()
}

fn fixture(joins: bool) -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = Engine::new(GroupStore::create(dir.path().join("store")).unwrap());
    engine
        .deploy(
            b"db",
            "app",
            [29; 32],
            b"",
            &manifest(joins),
            Box::new(NativeRuntime::new(&app::APP)),
        )
        .unwrap();
    (dir, engine)
}
fn mutate(engine: &mut Engine, name: &str, params: Value) {
    engine
        .invoke_mutation(b"db", "app", name, &params, &MutationOptions::default())
        .unwrap();
}
fn projects(engine: &mut Engine, start: usize, count: usize) {
    for at in (start..start + count).step_by(100) {
        mutate(
            engine,
            "seed_projects",
            args(json!({"start": at, "count": (start + count - at).min(100)})),
        );
    }
}

#[test]
#[ignore = "release measurement"]
fn historical() {
    let (_dir, mut engine) = fixture(false);
    projects(&mut engine, 0, 10);
    mutate(&mut engine, "seed_tasks", args(json!({"parents": 10})));
    let reader = engine.reader();
    let n = numeric("FLOWER_JOIN_N", 128);
    for cache in [0, 8 << 20] {
        reader.set_query_cache_bytes(cache);
        for (name, p, cardinality) in [
            ("point", args(json!({"key":"p00000"})), 1),
            ("mono", args(json!({"owner":"ada"})), 100),
        ] {
            let options = CallOptions::default();
            let call = || {
                reader
                    .invoke_query(b"db", "app", name, &p, &options)
                    .unwrap()
            };
            let answer = call();
            if name == "point" {
                assert_eq!(answer.as_object().unwrap()["name"], Value::from("p00000"));
            } else {
                assert_eq!(answer.as_array().unwrap().len(), cardinality);
            }
            let stats = reader.query_cache_stats();
            let samples = measure(
                || {
                    std::hint::black_box(call());
                },
                if cache == 0 && name == "mono" {
                    n
                } else {
                    n * 8
                },
            );
            let after = reader.query_cache_stats();
            raw(
                name,
                &samples,
                json!({"cache":cache, "rows":cardinality, "hits":after.hits-stats.hits, "misses":after.misses-stats.misses}),
            );
        }
    }
    let mut i = 0u32;
    let samples = measure(
        || {
            i += 1;
            mutate(
                &mut engine,
                "write_project",
                args(json!({"key":"historic","name":i.to_string()})),
            );
        },
        n,
    );
    raw("mutation", &samples, json!({}));
}

#[test]
#[ignore = "release measurement"]
fn indexed_parents() {
    let method = plan();
    let n = numeric("FLOWER_JOIN_N", 64);
    for parents in [1, 10, 100] {
        for unrelated in [0, 2_000] {
            // Complete the fixture before the first certified read anchors its
            // revision. Direct Engine mutations bypass the replicated journal.
            let (_dir, mut engine) = fixture(method == "joined");
            projects(&mut engine, 0, parents + unrelated);
            mutate(&mut engine, "seed_tasks", args(json!({"parents":parents})));
            let reader = engine.reader();
            let p = args(json!({"owner":"ada","view":0}));
            let call = |method| {
                reader
                    .invoke_query(b"db", "app", method, &p, &CallOptions::default())
                    .unwrap()
            };
            reader.set_query_cache_bytes(0);
            let reference = call("manual");
            assert_eq!(app::PROBES.get(), parents);
            let expected: Vec<_> = (0..100).map(|i| json!({"task_title":format!("t{i:05}"), "project_name":format!("p{:05}",i%parents)})).collect();
            assert_eq!(reference, args(json!(expected)));
            let view = reader.view().unwrap();
            let options = CallOptions::default();
            let authorized = view.authorize(b"db", "app", &method, &p, &options).unwrap();
            let (answer, certificate) = view
                .query_certified(b"db", &authorized, &p, &options)
                .unwrap();
            assert_eq!(answer, reference);
            for cache in [0, 8 << 20] {
                reader.set_query_cache_bytes(cache);
                // Install the first entry before collecting timed-hit counters.
                assert_eq!(call(&method), reference);
                let before = reader.query_cache_stats();
                let samples = measure(
                    || {
                        std::hint::black_box(call(&method));
                    },
                    n,
                );
                let after = reader.query_cache_stats();
                let hits = after.hits - before.hits;
                let misses = after.misses - before.misses;
                let calls = (n + 8) as u64;
                assert_eq!(
                    (hits, misses),
                    if cache == 0 { (0, calls) } else { (calls, 0) }
                );
                raw(
                    "parents",
                    &samples,
                    json!({"method":method, "parents":parents, "unrelated":unrelated,
                    "cache":cache, "rows":100, "manual_probes":parents, "dependencies":certificate.dependencies(), "broad":certificate.is_broad(), "certificate_bytes":certificate.allocation_cost(), "hits":hits, "misses":misses}),
                );
            }
        }
    }
}

struct Factory;
impl RuntimeFactory for Factory {
    fn build(&self, _: &[u8], _: &str, _: &[u8], _: &Value) -> Result<Box<dyn Runtime>, String> {
        Ok(Box::new(NativeRuntime::new(&app::APP)))
    }
}
async fn write(node: &Node, name: &str, p: Value) {
    let response = node
        .mutate(b"db", "app", name, &p, &MutationOptions::default())
        .await
        .unwrap();
    assert!(
        matches!(response.outcome, ResponseOutcome::Value(_)),
        "{:?}",
        response.outcome
    );
}
async fn event(rx: &mut mpsc::Receiver<HubMessage>) -> serde_json::Value {
    let msg = tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let HubMessage::Snapshot(event) = msg else {
        panic!("unexpected watch message: {msg:?}")
    };
    serde_json::from_slice(&event.value).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release measurement"]
async fn subscriptions() {
    let n = numeric("FLOWER_JOIN_TICKS", 32);
    let width = numeric("FLOWER_JOIN_WIDTH", 0);
    let method = plan();
    let period = Duration::from_micros(numeric("FLOWER_JOIN_PERIOD_US", 10_000) as u64);
    let dir = tempfile::tempdir().unwrap();
    let registry = Registry::new();
    let node = Node::open(
        1,
        &dir.path().join("node"),
        Arc::new(openraft::Config::default()),
        InProcessFactory::new(registry.clone()),
        Arc::new(Factory),
    )
    .await
    .unwrap();
    registry.register(1, node.raft().clone());
    node.initialize(BTreeSet::from([1])).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while node.status().leader != Some(1) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let response = node
        .deploy(
            b"db",
            "app",
            [29; 32],
            b"bench",
            &manifest(width != 0 && method == "joined"),
        )
        .await
        .unwrap();
    assert!(
        matches!(response.outcome, ResponseOutcome::Value(_)),
        "{:?}",
        response.outcome
    );
    write(&node, "seed_projects", args(json!({"start":0,"count":10}))).await;
    write(&node, "seed_tasks", args(json!({"parents":10}))).await;
    let node = Arc::new(node);
    let hub = Arc::new(Hub::new(node.clone()));
    let (stop, stopped) = watch::channel(false);
    let pump = tokio::spawn(hub.clone().run(stopped));
    let options = CallOptions {
        external: true,
        ..Default::default()
    };
    let point = args(json!({"key":"historic"}));
    let (initial, mut ordinary) = hub
        .subscribe(b"db", "app", "point", &point, &options)
        .await
        .unwrap();
    assert_eq!(initial.value, b"null");
    let mut views = Vec::new();
    for view in 0..width {
        let (initial, rx) = hub
            .subscribe(
                b"db",
                "app",
                &method,
                &args(json!({"owner":"ada","view":view})),
                &options,
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Vec<serde_json::Value>>(&initial.value)
                .unwrap()
                .len(),
            100
        );
        views.push(rx);
    }
    let mut isolated = Vec::new();
    if width > 0 {
        for tick in 0..n {
            let at = Instant::now();
            let title = format!("warm{tick}");
            write(
                &node,
                "write_project",
                args(json!({"key":"p00000","name":title})),
            )
            .await;
            for rx in &mut views {
                assert_eq!(event(rx).await[0]["project_name"], title);
            }
            isolated.push(nanos(at));
        }
        raw(
            "rename_watch",
            &isolated,
            json!({"width":width,"method":method,"evaluations":hub.evaluations(),"ticks":n}),
        );
    }
    let initial_evaluations = hub.evaluations();
    let mut reads = Vec::new();
    let mut writes = Vec::new();
    let mut relevant = Vec::new();
    let mut unrelated = Vec::new();
    let mut historical_watch = Vec::new();
    let mut total = Vec::new();
    let mut missed = 0;
    let start = tokio::time::Instant::now();
    for tick in 0..n {
        let arrival = start + period * tick as u32;
        tokio::time::sleep_until(arrival).await;
        let began = Instant::now();
        let shared = tick % 2 == 0;
        let title = format!("v{tick}");
        let at = Instant::now();
        write(
            &node,
            "write_project",
            args(json!({"key":if shared {"p00000"} else {"unused"}, "name":title})),
        )
        .await;
        let rename = at;
        let at = Instant::now();
        let current = node
            .query(b"db", "app", "point", &point, &options)
            .await
            .unwrap();
        std::hint::black_box(current);
        reads.push(nanos(at));
        let at = Instant::now();
        write(
            &node,
            "write_project",
            args(json!({"key":"historic","name":title})),
        )
        .await;
        writes.push(nanos(at));
        assert_eq!(event(&mut ordinary).await["name"], title);
        historical_watch.push(nanos(at));
        if shared {
            for rx in &mut views {
                assert_eq!(event(rx).await[0]["project_name"], title);
            }
            relevant.push(nanos(rename));
        } else {
            // Ordered ordinary snapshot is a processing barrier for the earlier commit.
            unrelated.push(nanos(rename));
        }
        total.push(nanos(began));
        if tokio::time::Instant::now() > arrival + period {
            missed += 1;
        }
    }
    let expected = n + n.div_ceil(2) * width;
    assert_eq!(hub.evaluations() - initial_evaluations, expected as u64);
    for (case, samples) in [
        ("mixed_read", reads),
        ("mixed_write", writes),
        ("ordinary_watch", historical_watch),
        ("rename_shared_cycle", relevant),
        ("rename_unrelated_cycle", unrelated),
        ("mixed_cycle", total),
    ] {
        raw(
            case,
            &samples,
            json!({"width":width,"method":method,"evaluations":expected,"ticks":n,"missed_period":missed,"period_us":period.as_micros()}),
        );
    }
    stop.send(true).unwrap();
    pump.await.unwrap();
    drop(hub);
    drop(views);
    drop(ordinary);
    Arc::try_unwrap(node)
        .unwrap_or_else(|_| panic!("outstanding node handle"))
        .shutdown()
        .await
        .unwrap();
}
