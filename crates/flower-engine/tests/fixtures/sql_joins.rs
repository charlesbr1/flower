// Named joins exercised through the SDK, manifest, actual policies and storage.
use super::{CallOptions, Fixture, NativeRuntime, Principal, Value, empty, ids};
use flower_engine::json::parse_value;
use flower_sdk::{
    CollectionRef, ReadCtx, SqlBudget, SqlQuery,
    access::{FieldAccess, Operand, Policy, Rule},
    prelude::*,
};

#[derive(FlowerType)]
pub struct Task {
    owner: String,
    project: Option<String>,
    share_fk: bool,
    visible: bool,
}
#[derive(FlowerType)]
pub struct Project {
    name: String,
    owner: String,
    visible: bool,
}
fn task_policy() -> Policy {
    Policy::new()
        .read(Operand::row(&["visible"]).eq(Operand::literal(true)))
        .write(Rule::allow())
        .field(
            "project",
            FieldAccess::new()
                .read(Operand::row(&["share_fk"]).eq(Operand::literal(true)))
                .write(Rule::allow()),
        )
}
fn project_policy() -> Policy {
    Policy::new()
        .read(
            Operand::row(&["visible"])
                .eq(Operand::literal(true))
                .and(Rule::stored("permits", Operand::subject())),
        )
        .write(Rule::allow())
        .field(
            "name",
            FieldAccess::new()
                .read(Operand::row(&["owner"]).eq(Operand::subject()))
                .write(Rule::allow()),
        )
}

#[collection(name = "permits", key = String, value = String)]
pub struct Permits;
#[collection(name = "projects", key = String, value = Project, access = project_policy)]
pub struct Projects;
#[collection(name = "tasks", key = String, value = Task, access = task_policy,
             index(name = "by_project", fields(project)),
             index(name = "by_owner", fields(owner)),
             reference(target = Projects, fields(project), on_delete = cascade))]
pub struct Tasks;

#[derive(FlowerType)]
pub struct Params {
    owner: String,
    limit: u32,
}
#[derive(FlowerType)]
pub struct Joined {
    id: String,
    parent: String,
    name: Omittable<String>,
}
const STATEMENT: &str = "SELECT t._key AS id, p._key AS parent, p.name AS name
    FROM tasks AS t INNER JOIN projects AS p ON t.project = p._key
    WHERE t.owner = :owner ORDER BY p._key, t._key LIMIT :limit";
pub static JOIN: SqlQuery<Params, Joined> = SqlQuery::new(
    "joined",
    STATEMENT,
    SqlBudget::scan(6000, 4_000_000, 10_000_000),
)
.require_index();
pub static SMALL: SqlQuery<Params, Joined> =
    SqlQuery::new("small", STATEMENT, SqlBudget::scan(10, 4_096, 10_000_000)).require_index();

fn params(limit: u32) -> Params {
    Params {
        owner: "work".into(),
        limit,
    }
}
#[query(timeout = "15s")]
pub fn joined(ctx: &mut QueryCtx<'_, '_>, owner: String, limit: u32) -> Result<Vec<Joined>> {
    JOIN.run(ctx, &Params { owner, limit })
}
#[query]
pub fn manual(ctx: &mut QueryCtx<'_, '_>, owner: String, limit: u32) -> Result<Vec<Joined>> {
    use std::collections::{HashMap, hash_map::Entry};
    let mut bounds = flower_sdk::RangeBounds::limited(100);
    bounds.prefix.push(Value::from(owner));
    let children = ctx.range(CollectionRef::local(Tasks::NAME), "by_owner", bounds)?;
    assert!(children.cursor.is_none(), "this fixture fits on one page");
    let mut parents = HashMap::new();
    let mut rows = Vec::new();
    for child in children.rows {
        let Some(Value::String(parent_id)) = child.value.as_object().unwrap().get("project") else {
            continue;
        };
        let parent = match parents.entry(parent_id.clone()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let found = ctx.get(
                    CollectionRef::local(Projects::NAME),
                    &Value::from(parent_id.as_str()),
                )?;
                entry.insert(found)
            }
        };
        if let Some(parent) = parent {
            rows.push(Joined {
                id: String::decode(child.key)?,
                parent: parent_id.clone(),
                name: Omittable::decode_field(parent.as_object().unwrap().get("name").cloned())?,
            });
        }
    }
    rows.sort_by(|a, b| (&a.parent, &a.id).cmp(&(&b.parent, &b.id)));
    rows.truncate(limit as usize);
    Ok(rows)
}

#[query(name = "small")]
pub fn small_method(ctx: &mut QueryCtx<'_, '_>) -> Result<Value> {
    Ok(match SMALL.run(ctx, &params(100)) {
        Ok(rows) => rows.encode()?,
        Err(error) => Value::String(error.code),
    })
}
#[mutation]
pub fn write(
    ctx: &mut MutationCtx<'_, '_>,
    table: String,
    id: String,
    row: Option<Value>,
) -> Result<()> {
    let source = CollectionRef::local(&table);
    match row {
        Some(row) => ctx.set(source, &Value::from(id), row),
        None => ctx.delete(source, &Value::from(id)),
    }
}
#[mutation]
pub fn staged_abort(ctx: &mut MutationCtx<'_, '_>, project: Project) -> Result<()> {
    Projects::set(ctx, &"shared".into(), &project)?;
    let rows = JOIN.run(ctx, &params(20))?;
    let mut error = flower_sdk::fail("abort_test", "discard the staged rename");
    error.details = Some(rows.encode()?);
    Err(error)
}

#[mutation]
pub fn complete_reference(ctx: &mut MutationCtx<'_, '_>) -> Result<Value> {
    let parent = String::from("new-parent");
    Tasks::set(
        ctx,
        &String::from("new-task"),
        &Task {
            owner: "work".into(),
            project: Some(parent.clone()),
            share_fk: true,
            visible: true,
        },
    )?;
    // The parent is absent in this snapshot. Establish the FK in the same
    // mutation before commit, then repeat against the updated overlay.
    let before = JOIN.run(ctx, &params(20))?.encode()?;
    Projects::set(ctx, &parent, &project("ada", true, "New"))?;
    let after = JOIN.run(ctx, &params(20))?.encode()?;
    Ok(Value::Array(vec![before, after]))
}

#[mutation]
pub fn seed_pairs(ctx: &mut MutationCtx<'_, '_>, start: u32, count: u32) -> Result<()> {
    for number in start..start + count {
        let id = format!("pair-{number:05}");
        Projects::set(
            ctx,
            &id,
            &Project {
                owner: "ada".into(),
                visible: true,
                name: "shared name".into(),
            },
        )?;
        Tasks::set(
            ctx,
            &id,
            &Task {
                owner: "work".into(),
                project: Some(id.clone()),
                share_fk: true,
                visible: true,
            },
        )?;
    }
    Ok(())
}

static APP: App = App::new(&[
    &Permits,
    &Projects,
    &Tasks,
    &JOIN,
    &SMALL,
    &JOINED,
    &MANUAL,
    &SMALL_METHOD,
    &WRITE,
    &STAGED_ABORT,
    &SEED_PAIRS,
    &COMPLETE_REFERENCE,
]);

fn fixture(name: &str) -> Fixture {
    let manifest = NativeRuntime::new(&APP).manifest().unwrap();
    Fixture::with_app(name, manifest, &APP)
}
fn write_row(f: &mut Fixture, table: &str, id: &str, row: Option<Value>) {
    f.mutate(
        "write",
        WriteArgs {
            table: table.into(),
            id: id.into(),
            row,
        }
        .encode()
        .unwrap(),
    )
    .unwrap();
}
fn project(owner: &str, visible: bool, name: &str) -> Project {
    Project {
        name: name.into(),
        owner: owner.into(),
        visible,
    }
}
fn put_project(f: &mut Fixture, id: &str, owner: &str, visible: bool, name: &str) {
    write_row(
        f,
        "projects",
        id,
        Some(project(owner, visible, name).encode().unwrap()),
    );
}
fn put_task(f: &mut Fixture, id: &str, project: Option<&str>, share_fk: bool) {
    write_row(
        f,
        "tasks",
        id,
        Some(
            Task {
                owner: "work".into(),
                project: project.map(Into::into),
                share_fk,
                visible: true,
            }
            .encode()
            .unwrap(),
        ),
    );
}
fn permit(f: &mut Fixture, who: &str) {
    write_row(f, "permits", who, Some(Value::from("ok")));
}
fn result(f: &Fixture, limit: u32) -> Value {
    f.query("joined", params(limit).encode().unwrap()).unwrap()
}

#[test]
fn inner_applies_each_callers_rules_before_matching_and_projecting() {
    let mut f = fixture("inner-policy");
    assert_eq!(result(&f, 20), Value::Array(Vec::new()));
    permit(&mut f, "ada");
    permit(&mut f, "bob");
    put_project(&mut f, "shared", "ada", true, "Alpha");
    put_project(&mut f, "hidden", "ada", false, "Secret");
    put_project(&mut f, "masked", "bob", true, "Beta");
    for (id, project, share_fk) in [
        ("b", Some("shared"), true),
        ("a", Some("shared"), true),
        ("c", Some("masked"), true),
        ("d", Some("hidden"), true),
        ("e", Some("shared"), false),
        ("f", None, true),
    ] {
        put_task(&mut f, id, project, share_fk);
    }
    write_row(
        &mut f,
        "tasks",
        "unreadable",
        Some(
            Task {
                owner: "work".into(),
                project: Some("shared".into()),
                share_fk: true,
                visible: false,
            }
            .encode()
            .unwrap(),
        ),
    );
    let ours = result(&f, 20);
    assert_eq!(
        ours,
        f.query("manual", params(20).encode().unwrap()).unwrap()
    );
    assert_eq!(ours, parse_value(br#"[{"id":"c","parent":"masked"},{"id":"a","parent":"shared","name":"Alpha"},{"id":"b","parent":"shared","name":"Alpha"}]"#).unwrap());
    assert_eq!(ids(&result(&f, 2)), ["c", "a"]);
    let as_bob = CallOptions {
        principal: Some(Principal::new("bob".into(), None, None).unwrap()),
        ..Default::default()
    };
    let theirs = f
        .engine
        .invoke_query(
            b"db",
            "sql",
            "joined",
            &params(20).encode().unwrap(),
            &as_bob,
        )
        .unwrap();
    assert_eq!(theirs, parse_value(br#"[{"id":"c","parent":"masked","name":"Beta"},{"id":"a","parent":"shared"},{"id":"b","parent":"shared"}]"#).unwrap());
    assert_eq!(
        theirs,
        f.engine
            .invoke_query(
                b"db",
                "sql",
                "manual",
                &params(20).encode().unwrap(),
                &as_bob
            )
            .unwrap()
    );
    let aborted = f
        .mutate(
            "staged_abort",
            StagedAbortArgs {
                project: project("ada", true, "Temp"),
            }
            .encode()
            .unwrap(),
        )
        .unwrap_err();
    assert_eq!(aborted.code, "abort_test");
    assert_eq!(
        aborted.details.unwrap().as_array().unwrap()[1]
            .as_object()
            .unwrap()["name"],
        Value::from("Temp")
    );
    assert_eq!(result(&f, 20), ours);
    write_row(&mut f, "projects", "shared", None);
    assert_eq!(ids(&result(&f, 20)), ["c"]);
}

#[test]
fn missing_parent_reads_observe_the_same_mutations_staged_insert() {
    let mut f = fixture("inner-staged-insert");
    permit(&mut f, "ada");
    let results = f.mutate("complete_reference", empty()).unwrap();
    let answers = results.as_array().unwrap();
    assert!(answers[0].as_array().unwrap().is_empty());
    assert_eq!(ids(&answers[1]), ["new-task"]);
    assert_eq!(result(&f, 20), answers[1]);
}

#[test]
fn parent_and_policy_point_dependencies_reuse_and_repair_the_cached_answer() {
    use flower_engine::engine::{MutationOptions, PrepareOutcome};
    let mut f = fixture("join-repair");
    let reader = f.engine.reader();
    reader.set_query_cache_bytes(1 << 20);
    let mut position = 0;
    let mut write = |table: &str, id: &str, row: Option<Value>| {
        let args = WriteArgs {
            table: table.into(),
            id: id.into(),
            row,
        }
        .encode()
        .unwrap();
        let options = MutationOptions {
            call: Fixture::who(),
            ..Default::default()
        };
        let PrepareOutcome::Patch(prepared) = f
            .engine
            .prepare_mutation(b"db", "sql", "write", &args, &options)
            .unwrap()
        else {
            panic!("expected a prepared mutation")
        };
        position += 1;
        f.engine
            .apply_patch(&prepared.patch, position)
            .unwrap()
            .result
            .unwrap();
    };
    let query = |method: &str, args: Value, expect_hit: bool| {
        let before = reader.query_cache_stats();
        let value = reader
            .invoke_query(b"db", "sql", method, &args, &Fixture::who())
            .unwrap();
        let after = reader.query_cache_stats();
        assert_eq!(
            (after.hits - before.hits, after.misses - before.misses),
            if expect_hit { (1, 0) } else { (0, 1) },
            "{method}"
        );
        value
    };
    let joined = |hit| query("joined", params(20).encode().unwrap(), hit);
    let small = |hit| query("small", empty(), hit);
    let parent = |name: &str| Some(project("ada", true, name).encode().unwrap());
    let child = Some(
        Task {
            owner: "work".into(),
            project: Some("shared".into()),
            share_fk: true,
            visible: true,
        }
        .encode()
        .unwrap(),
    );
    let permit = Some(Value::from("ok"));
    write("permits", "ada", permit.clone());
    write("projects", "shared", parent("Before"));
    write("tasks", "a", child.clone());
    let original = joined(false);
    assert_eq!(joined(true), original);
    write("projects", "other", parent("Elsewhere"));
    assert_eq!(joined(true), original);
    write("projects", "shared", parent("After"));
    assert_ne!(joined(false), original);
    write("permits", "ada", None);
    assert!(joined(false).as_array().unwrap().is_empty());
    write("permits", "ada", permit.clone());
    assert_eq!(ids(&joined(false)), ["a"]);

    // The guest catches a budget error and returns its code. Its cached
    // answer still tracks the offending record or overfull equality bucket.
    let budget = Value::from(flower_sql::SQL_BUDGET);
    for (table, key, large, fixed) in [
        (
            "projects",
            "shared",
            parent(&"x".repeat(8192)),
            parent("Fits"),
        ),
        (
            "permits",
            "ada",
            Some(Value::from("x".repeat(8192))),
            permit,
        ),
    ] {
        write(table, key, large);
        assert_eq!(small(false), budget);
        assert_eq!(small(true), budget);
        write("projects", "other", parent(table));
        assert_eq!(small(true), budget);
        write(table, key, fixed);
        assert_eq!(ids(&small(false)), ["a"]);
        assert_eq!(ids(&small(true)), ["a"]);
    }
    for i in 0..10 {
        write("tasks", &format!("extra-{i}"), child.clone());
    }
    assert_eq!(small(false), budget);
    assert_eq!(small(true), budget);
    for i in 0..10 {
        write("tasks", &format!("extra-{i}"), None);
    }
    assert_eq!(ids(&small(false)), ["a"]);
    assert_eq!(ids(&small(true)), ["a"]);
}

#[test]
fn a_row_only_policy_preserves_required_right_fields() {
    let encoded = NativeRuntime::new(&APP)
        .manifest()
        .unwrap()
        .canonical_json()
        .unwrap();
    let mut definition: serde_json::Value = serde_json::from_str(&encoded).unwrap();
    for plan in definition["sql"].as_array_mut().unwrap() {
        let field = plan["row"]["fields"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|f| f["name"] == "name")
            .unwrap();
        field["optional"] = false.into();
    }
    let bind = |definition: &serde_json::Value| {
        let manifest = parse_value(&serde_json::to_vec(definition).unwrap()).unwrap();
        flower_engine::descriptors::load_module(&manifest)
    };
    assert!(bind(&definition).is_err());
    let projects = definition["collections"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|c| c["name"] == "projects")
        .unwrap();
    projects["access"]["fields"]
        .as_object_mut()
        .unwrap()
        .clear();
    assert!(bind(&definition).is_ok());
}

#[test]
fn deployment_rechecks_reference_and_required_left_index() {
    for field in ["references", "indexes"] {
        let mut f = fixture(&format!("join-redeploy-{field}"));
        let mut manifest = NativeRuntime::new(&APP).manifest().unwrap();
        let Value::Object(root) = &mut manifest else {
            unreachable!()
        };
        let Some(Value::Array(collections)) = root.get_mut("collections") else {
            unreachable!()
        };
        let tasks = collections
            .iter_mut()
            .find(|c| c.as_object().unwrap()["name"] == Value::from("tasks"))
            .unwrap();
        let Value::Object(tasks) = tasks else {
            unreachable!()
        };
        let Some(Value::Array(list)) = tasks.get_mut(field) else {
            unreachable!()
        };
        if field == "indexes" {
            list.retain(|i| i.as_object().unwrap()["name"] != Value::from("by_owner"));
        } else {
            list.clear();
        }
        let error = f
            .engine
            .deploy(
                b"db",
                "sql",
                [95; 32],
                b"",
                &manifest,
                Box::new(NativeRuntime::new(&APP)),
            )
            .unwrap_err();
        let diagnostic = error.message;
        assert!(
            diagnostic.contains(if field == "indexes" {
                "requires an index"
            } else {
                "declared single-field reference"
            }),
            "{diagnostic}"
        );
        assert!(result(&f, 1).as_array().unwrap().is_empty());
    }
}

#[test]
fn excess_join_dependencies_use_the_existing_broad_certificate() {
    let mut f = fixture("join-broad");
    permit(&mut f, "ada");
    // 2,048 left records plus 2,048 right records, the equality bucket and
    // the permit record exceed the 4,096-dependency certificate limit.
    for start in (0..2048).step_by(128) {
        f.mutate(
            "seed_pairs",
            SeedPairsArgs { start, count: 128 }.encode().unwrap(),
        )
        .unwrap();
    }
    let args = params(1).encode().unwrap();
    let options = Fixture::who();
    let view = f.engine.reader().view().unwrap();
    let auth = view
        .authorize(b"db", "sql", "joined", &args, &options)
        .unwrap();
    let (answer, certificate) = view.query_certified(b"db", &auth, &args, &options).unwrap();
    assert_eq!(ids(&answer), ["pair-00000"]);
    assert!(certificate.is_broad());
}
