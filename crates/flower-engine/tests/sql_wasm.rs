#[path = "../../../examples/sql-queries/test-support.rs"]
mod example;

use flower_engine::{
    engine::{CallOptions, Engine, MutationOptions},
    json::parse_value,
    runtime::wasm::WasmBackend,
    storage::GroupStore,
};
use flower_sdk::Value;

#[test]
fn typed_sql_example_executes_through_real_wasm() {
    let wasm = example::wasm();
    let mut runtime = WasmBackend::new().unwrap();
    runtime.register("sql", &wasm).unwrap();
    let manifest = runtime.manifest("sql").unwrap();
    let module = flower_engine::descriptors::load_module(&manifest).unwrap();
    assert!(module.sql.contains_key("orders.open"));
    assert!(module.sql.contains_key("tasks.with_project"));
    assert_eq!(module.sql_endpoints.len(), 1);
    assert!(module.http.contains_key("sql"));
    assert_eq!(
        module.collections[0]
            .value_schema
            .to_value()
            .unwrap()
            .as_object()
            .unwrap()["type"],
        Value::from("object")
    );
    let path = std::env::temp_dir().join(format!("flower-sql-wasm-{}", std::process::id()));
    let mut engine = Engine::new(GroupStore::create(&path).unwrap());
    engine
        .deploy(b"db", "sql", [92; 32], &wasm, &manifest, Box::new(runtime))
        .unwrap();
    for (id, total) in [
        ("a", "9007199254740992"),
        ("b", "9007199254740993"),
        ("c", "10"),
    ] {
        let args = parse_value(
            format!(
                r#"{{"id":"{id}","order":{{"owner":"ada","status":"open","total":"{total}"}}}}"#
            )
            .as_bytes(),
        )
        .unwrap();
        engine
            .invoke_mutation(
                b"db",
                "sql",
                "put_order",
                &args,
                &MutationOptions::default(),
            )
            .unwrap();
    }
    let args = parse_value(br#"{"owner":"ada","min_total":"9007199254740992","limit":1}"#).unwrap();
    let result = engine
        .invoke_query(b"db", "sql", "open_orders", &args, &CallOptions::default())
        .unwrap();
    assert_eq!(
        result,
        parse_value(br#"[{"id":"b","total":"9007199254740993"}]"#).unwrap()
    );
    let dynamic = parse_value(br#"{"statement":"SELECT _key AS id, total FROM orders WHERE owner = :owner AND total >= :min ORDER BY total DESC LIMIT 1","params":{"owner":"ada","min":"9007199254740992"}}"#).unwrap();
    let external = CallOptions {
        external: true,
        ..Default::default()
    };
    let result = engine
        .invoke_query(b"db", "sql", "sql", &dynamic, &external)
        .unwrap();
    assert_eq!(
        result,
        parse_value(br#"[{"id":"b","total":"9007199254740993"}]"#).unwrap()
    );
    let other_projection = parse_value(br#"{"statement":"SELECT status AS state FROM orders WHERE _key = :id LIMIT 1","params":{"id":"a"}}"#).unwrap();
    assert_eq!(
        engine
            .invoke_query(b"db", "sql", "sql", &other_projection, &external)
            .unwrap(),
        parse_value(br#"[{"state":"open"}]"#).unwrap()
    );
    let explained = engine
        .invoke_query(b"db", "sql", "sql_explain", &other_projection, &external)
        .unwrap();
    assert_eq!(
        explained.as_object().unwrap()["access"],
        Value::from("primary_key_lookup")
    );
    let explain = engine
        .invoke_query(
            b"db",
            "sql",
            "explain_open_orders",
            &Value::Object(Default::default()),
            &CallOptions::default(),
        )
        .unwrap();
    assert_eq!(
        explain.as_object().unwrap()["access"],
        Value::from("index_equality")
    );
    assert_eq!(
        explain.as_object().unwrap()["index"],
        Value::from("by_owner_status")
    );
    let mutate = |engine: &mut Engine, name, args: serde_json::Value| {
        let args = parse_value(&serde_json::to_vec(&args).unwrap()).unwrap();
        engine
            .invoke_mutation(b"db", "sql", name, &args, &MutationOptions::default())
            .unwrap();
    };
    use serde_json::json;
    for (id, shared, show) in [
        ("p", true, true),
        ("hidden", false, true),
        ("masked", true, false),
    ] {
        mutate(
            &mut engine,
            "put_project",
            json!({"id":id, "project":{"owner":"ada", "shared":shared, "show_name":show, "name":id}}),
        );
    }
    for (title, project) in [
        ("b", Some("p")),
        ("a", Some("p")),
        ("c", None),
        ("d", Some("hidden")),
        ("e", Some("masked")),
    ] {
        mutate(
            &mut engine,
            "put_task",
            json!({"id":title, "task":{"title":title,"owner":"ada","project":project}}),
        );
    }
    let tasks = |name, owner: &str, limit, principal| {
        let args = parse_value(&serde_json::to_vec(&json!({"owner":owner,"limit":limit})).unwrap())
            .unwrap();
        let value = engine
            .invoke_query(
                b"db",
                "sql",
                name,
                &args,
                &CallOptions {
                    principal,
                    external: true,
                    ..Default::default()
                },
            )
            .unwrap();
        serde_json::from_slice::<serde_json::Value>(&flower_engine::json::render(&value).unwrap())
            .unwrap()
    };
    let visible = json!([{"task_title":"a","project_name":"p"},{"task_title":"b","project_name":"p"},{"task_title":"e"}]);
    assert_eq!(tasks("project_tasks", "ada", 10, None), visible);
    assert_eq!(tasks("project_tasks", "ada", 1, None), json!([visible[0]]));
    assert_eq!(tasks("project_tasks", "nobody", 10, None), json!([]));
    let ada = || Some(flower_sdk::Principal::new("ada".into(), None, None).unwrap());
    assert_eq!(
        tasks("project_tasks", "ada", 10, ada()),
        json!([visible[0], visible[1], {"task_title":"d","project_name":"hidden"},{"task_title":"e","project_name":"masked"}])
    );
    drop(engine);
    std::fs::remove_file(path).unwrap();
}
