//! Exercise the guide's task schema, typed write and secondary indexes in Wasm.
use doc_snippets::collections::{
    DueBetweenArgs, Priority, Project, PutProjectArgs, PutTaskArgs, ReassignTasksArgs, Task,
};
use flower_engine::{
    engine::{CallOptions, Engine, MutationOptions},
    runtime::wasm::WasmBackend,
    storage::GroupStore,
};
use flower_sdk::{FlowerType, Value};
use std::path::Path;

#[test]
fn task_write_example_runs_in_wasm() {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let target = workspace.join("target/sql-writes-guest");
    let build = std::process::Command::new(env!("CARGO"))
        .current_dir(workspace)
        .env("CARGO_TARGET_DIR", &target)
        .args([
            "build",
            "--locked",
            "--release",
            "--target",
            "wasm32-unknown-unknown",
            "-p",
            "doc-snippets",
        ])
        .output()
        .unwrap();
    assert!(
        build.status.success(),
        "{}",
        String::from_utf8_lossy(&build.stderr)
    );
    let wasm =
        std::fs::read(target.join("wasm32-unknown-unknown/release/doc_snippets.wasm")).unwrap();
    let mut runtime = WasmBackend::new().unwrap();
    runtime.register("app", &wasm).unwrap();
    let manifest = runtime.manifest("app").unwrap();
    let db = target.join(format!("example-{}.redb", std::process::id()));
    let mut engine = Engine::new(GroupStore::create(&db).unwrap());
    engine
        .deploy(b"db", "app", [42; 32], &wasm, &manifest, Box::new(runtime))
        .unwrap();
    let mutation = MutationOptions::default();
    for id in ["one", "two"] {
        let args = PutProjectArgs {
            id: id.into(),
            project: Project { name: id.into() },
        };
        engine
            .invoke_mutation(
                b"db",
                "app",
                "put_project",
                &args.encode().unwrap(),
                &mutation,
            )
            .unwrap();
    }
    for (id, project) in [("a", "one"), ("b", "one"), ("c", "two")] {
        let task = Task {
            project: project.into(),
            title: id.into(),
            owner: "old".into(),
            priority: Priority::Normal,
            due: 7,
            tags: Vec::new(),
            notes: None,
        };
        let args = PutTaskArgs {
            id: id.into(),
            task,
        };
        engine
            .invoke_mutation(b"db", "app", "put_task", &args.encode().unwrap(), &mutation)
            .unwrap();
    }
    let titles = |engine: &Engine, owner: &str| {
        let args = DueBetweenArgs {
            owner: owner.into(),
            since: 0,
            until: 10,
            after: None,
        };
        let result = engine
            .invoke_query(
                b"db",
                "app",
                "due_between",
                &args.encode().unwrap(),
                &CallOptions::default(),
            )
            .unwrap();
        doc_snippets::collections::DuePage::decode(result)
            .unwrap()
            .titles
    };
    let explained = engine
        .invoke_query(
            b"db",
            "app",
            "explain_reassign",
            &Value::Object(Default::default()),
            &CallOptions::default(),
        )
        .unwrap();
    assert_eq!(
        explained.as_object().unwrap()["index"],
        Value::from("by_project")
    );
    assert_eq!(titles(&engine, "old"), ["a", "b", "c"]);
    for (project, count) in [("missing", 0), ("one", 2), ("one", 2)] {
        let args = ReassignTasksArgs {
            project: project.into(),
            new_owner: "new".into(),
        };
        let result = engine
            .invoke_mutation(
                b"db",
                "app",
                "reassign_tasks",
                &args.encode().unwrap(),
                &mutation,
            )
            .unwrap();
        assert_eq!(u32::decode(result).unwrap(), count);
    }
    assert_eq!(titles(&engine, "old"), ["c"]);
    assert_eq!(titles(&engine, "new"), ["a", "b"]);
    drop(engine);
    std::fs::remove_file(db).unwrap();
}

#[test]
fn deployment_binds_each_write_to_its_declaring_catalog() {
    use flower_engine::{descriptors::load_module, runtime::NativeRuntime};
    let manifest = NativeRuntime::new(&doc_snippets::collections::APP)
        .manifest()
        .unwrap();
    let module = load_module(&manifest).unwrap();
    assert_eq!(module.sql_writes["tasks.reassign"].collection(), "tasks");
    assert!(module.sql.is_empty());

    for change in [
        "undeclared",
        "missing-index",
        "readonly",
        "duplicate",
        "scan",
        "missing-targets",
    ] {
        let Value::Object(mut root) = manifest.clone() else {
            unreachable!()
        };
        let Some(Value::Array(plans)) = root.get_mut("sql") else {
            unreachable!()
        };
        let Value::Object(plan) = &mut plans[0] else {
            unreachable!()
        };
        match change {
            "undeclared" => {
                plan.insert(
                    "statement".into(),
                    Value::from(
                        "UPDATE foreign_tasks SET owner = :new_owner WHERE project = :project",
                    ),
                );
            }
            "missing-index" => {
                plan.insert(
                    "statement".into(),
                    Value::from("UPDATE tasks SET owner = :new_owner WHERE title = :project"),
                );
            }
            "readonly" => {
                plan.remove("kind");
            }
            "duplicate" => plans.push(plans[0].clone()),
            "scan" => {
                plan.insert("allow_scan".into(), Value::Bool(true));
            }
            "missing-targets" => {
                plan.remove("targets");
            }
            _ => unreachable!(),
        }
        assert!(load_module(&Value::Object(root)).is_err(), "{change}");
    }
}
