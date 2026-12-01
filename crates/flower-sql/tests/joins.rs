extern crate alloc;

use flower_sdk::{FlowerType, SqlBudget, Value, typed::Omittable};
use flower_sql::{Access, Index, Plan, SQL_BUDGET, SQL_INVALID, SourceSchema, named_sources};

#[derive(FlowerType)]
struct Task {
    owner: String,
    project: Option<String>,
}

#[derive(FlowerType)]
struct Project {
    name: String,
}

#[derive(FlowerType, PartialEq, Debug)]
struct Output {
    id: String,
    name: Omittable<String>,
}

#[derive(FlowerType)]
struct Args {
    owner: String,
    limit: u32,
}

const SELECT: &str = "SELECT t._key AS id, p.name FROM tasks AS t
    INNER JOIN projects AS p ON t.project = p._key
    WHERE t.owner = :owner ORDER BY p.name DESC LIMIT :limit";

fn source<T: FlowerType>(redactable: bool) -> SourceSchema {
    SourceSchema {
        key: String::SCHEMA,
        value: T::SCHEMA,
        redactable,
    }
}

fn bind(sql: &str) -> flower_sdk::Result<Plan> {
    Plan::bind_join(
        sql,
        source::<Task>(false),
        source::<Project>(true),
        Args::SCHEMA,
        Output::SCHEMA,
        SqlBudget::new(100, 100_000, 100_000),
    )
}

#[test]
fn left_index_and_right_primary_key_are_independent() {
    let (left, right) = named_sources(SELECT).unwrap();
    let right = right.unwrap();
    assert_eq!(
        (
            left.as_str(),
            right.collection.as_str(),
            right.foreign_key.as_str()
        ),
        ("tasks", "projects", "project")
    );
    let indexes = [Index {
        name: "by_owner".into(),
        fields: vec!["owner".into()],
    }];
    let plan = bind(SELECT).unwrap().with_indexes(&indexes, false).unwrap();
    let args = Args {
        owner: "ada".into(),
        limit: 3,
    }
    .encode()
    .unwrap();
    assert!(matches!(
        plan.access(&args).unwrap(),
        Access::IndexEquality {
            index: "by_owner",
            ..
        }
    ));
    let explain = plan.explain();
    let info = explain.as_object().unwrap();
    let join = info["join"].as_object().unwrap();
    assert_eq!(join["kind"], Value::from("inner"));
    assert_eq!(join["access"], Value::from("primary_key_lookup"));
    assert_eq!(join["max_record_probes"], Value::Number(100.0));
    assert_eq!(info["max_record_probes"], Value::Number(200.0));
    assert_eq!(
        info["record_probe_scope"],
        Value::from("source_access_only")
    );
    let right_filter = SELECT.replace("t.owner = :owner", "p.name = :owner");
    assert!(
        bind(&right_filter)
            .unwrap()
            .with_indexes(&indexes, false)
            .is_err()
    );
    let reverse = SELECT.replace("t.project = p._key", "p._key = t.project");
    assert_eq!(bind(&reverse).unwrap(), bind(SELECT).unwrap());
}

#[test]
fn many_to_one_filters_visible_pairs_then_orders_by_left_key() {
    let plan = bind(SELECT).unwrap();
    let args = Args {
        owner: "ada".into(),
        limit: 3,
    }
    .encode()
    .unwrap();
    let mut ev = plan.join_evaluator(&args, 0).unwrap();
    let parent = Project {
        name: "shared".into(),
    }
    .encode()
    .unwrap();
    let masked_parent = Value::Object(Default::default());
    for (id, project, owner, right, visible_parent) in [
        ("c", Some("p"), "ada", "p", &parent),
        ("b", Some("p"), "ada", "p", &parent),
        ("a", Some("p"), "ada", "p", &parent),
        ("other", Some("p"), "bert", "p", &parent),
        ("null", None, "ada", "p", &parent),
        ("different", Some("q"), "ada", "p", &parent),
        ("masked", Some("q"), "ada", "q", &masked_parent),
    ] {
        let row = Task {
            owner: owner.into(),
            project: project.map(String::from),
        }
        .encode()
        .unwrap();
        ev.push_joined(Value::from(id), &row, &Value::from(right), visible_parent)
            .unwrap();
    }
    let result: Vec<_> = ev
        .finish()
        .unwrap()
        .into_iter()
        .map(|row| Output::decode(row).unwrap())
        .collect();
    assert_eq!(
        result,
        ["a", "b", "c"].map(|id| Output {
            id: id.into(),
            name: Omittable::Present("shared".into())
        })
    );

    let row = Task {
        owner: "ada".into(),
        project: Some("p".into()),
    }
    .encode()
    .unwrap();
    let mut ev = plan.join_evaluator(&args, 0).unwrap();
    ev.push_joined(
        Value::from("visible"),
        &row,
        &Value::from("p"),
        &masked_parent,
    )
    .unwrap();
    assert_eq!(
        Output::decode(ev.finish().unwrap().remove(0)).unwrap().name,
        Omittable::Missing
    );
}

#[test]
fn reject_invalid_join_scopes_types_and_contracts() {
    for (original, replacement) in [
        ("p.name FROM", "name FROM"),
        ("p.name FROM", "x.name FROM"),
        ("INNER JOIN projects AS p", "INNER JOIN tasks AS p"),
        ("AS p ON", "AS t ON"),
        ("t.project = p._key", "t.project = p.name"),
        ("t.project = p._key", "t.project != p._key"),
        ("AS id", "AS name"),
        ("t.project = p._key", "t.project[0] = p._key"),
        ("p.name DESC", "projects.name DESC"),
        ("INNER JOIN", "FULL JOIN"),
        ("INNER JOIN", "CROSS JOIN"),
        ("INNER JOIN", "RIGHT JOIN"),
        ("WHERE", "INNER JOIN more AS m ON t.project = m._key WHERE"),
        ("SELECT t._key AS id, p.name", "SELECT *"),
        ("FROM tasks", "FROM other.tasks"),
        ("WHERE t.owner", "WHERE p.missing"),
        ("LIMIT :limit", "LIMIT t.owner"),
    ] {
        let sql = SELECT.replace(original, replacement);
        assert_eq!(bind(&sql).unwrap_err().code, SQL_INVALID, "{sql}");
    }
    let right = SourceSchema {
        key: flower_sdk::typed::DecimalI64::SCHEMA,
        ..source::<Project>(true)
    };
    assert!(
        Plan::bind_join(
            SELECT,
            source::<Task>(false),
            right,
            Args::SCHEMA,
            Output::SCHEMA,
            SqlBudget::new(100, 100_000, 100_000)
        )
        .is_err()
    );

    #[derive(FlowerType)]
    struct Required {
        id: String,
        name: String,
    }
    let strict = |redact| {
        Plan::bind_join(
            SELECT,
            source::<Task>(true),
            source::<Project>(redact),
            Args::SCHEMA,
            Required::SCHEMA,
            SqlBudget::new(100, 100_000, 100_000),
        )
    };
    assert!(strict(false).is_ok());
    assert!(strict(true).is_err());
}

#[test]
fn join_is_rejected_by_both_single_source_entry_points() {
    let sql =
        "SELECT p.name FROM tasks AS t INNER JOIN projects AS p ON t.project = p._key LIMIT 1";
    assert_eq!(flower_sql::collection(sql).unwrap_err().code, SQL_INVALID);
    assert_eq!(
        Plan::bind_dynamic(
            sql,
            String::SCHEMA,
            Task::SCHEMA,
            &Value::Null,
            SqlBudget::new(10, 1024, 1024),
            false
        )
        .unwrap_err()
        .code,
        SQL_INVALID
    );
}

#[test]
fn right_input_uses_the_same_byte_and_work_ceiling_as_output() {
    let plan = bind(SELECT).unwrap();
    let args = Args {
        owner: "ada".into(),
        limit: 3,
    }
    .encode()
    .unwrap();
    let mut ev = plan.join_evaluator(&args, 512).unwrap();
    let capacity = ev.remaining_input_bytes();
    ev.charge_input(17).unwrap();
    assert_eq!(ev.remaining_input_bytes(), capacity - 17);
    ev.limit_work(ev.work() as u64 + 9);
    assert_eq!(ev.remaining_input_bytes(), 9);
    assert_eq!(ev.charge_input(10).unwrap_err().code, SQL_BUDGET);
}

#[test]
fn rejected_pairs_spend_the_candidate_budget() {
    let plan = Plan::bind_join(
        SELECT,
        source::<Task>(false),
        source::<Project>(true),
        Args::SCHEMA,
        Output::SCHEMA,
        SqlBudget::new(1, 100_000, 100_000),
    )
    .unwrap();
    let args = Args {
        owner: "ada".into(),
        limit: 1,
    }
    .encode()
    .unwrap();
    assert!(plan.evaluator(&args, 0).is_err());
    let mut ev = plan.join_evaluator(&args, 0).unwrap();
    let task = Task {
        owner: "ada".into(),
        project: None,
    }
    .encode()
    .unwrap();
    let parent = Project {
        name: "test".into(),
    }
    .encode()
    .unwrap();
    let push = |ev: &mut flower_sql::JoinEvaluator<'_>| {
        ev.push_joined(Value::from("a"), &task, &Value::from("p"), &parent)
    };
    push(&mut ev).unwrap();
    assert_eq!(push(&mut ev).unwrap_err().code, SQL_BUDGET);
}
