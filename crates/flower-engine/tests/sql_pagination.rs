//! Exercise the real guest entry point, catalog binding and session certificate.
extern crate alloc;
use flower_engine::{
    GroupStore,
    engine::{CallOptions, Engine, MutationOptions},
    pagination::{SqlPagePosition, SqlPageRequest},
    runtime::NativeRuntime,
};
use flower_sdk::{Principal, Value};

mod guest {
    use flower_sdk::{
        SqlBudget, SqlQuery,
        access::{FieldAccess, Operand, Policy, Rule},
        prelude::*,
    };
    #[derive(FlowerType)]
    pub struct Parcel {
        pub org: String,
        pub driver: String,
        pub priority: u32,
        pub label: String,
    }
    fn policy() -> Policy {
        Policy::new()
            .read(Operand::row(&["driver"]).eq(Operand::subject()))
            .write(Rule::allow())
            .field(
                "label",
                FieldAccess::new().read(Rule::deny()).write(Rule::allow()),
            )
    }
    #[collection(name="parcels",key=String,value=Parcel,access=policy,
        index(name="broad",fields(org,priority),ranked),
        index(name="exact",fields(org,driver,priority),ranked))]
    pub struct Parcels;
    #[derive(FlowerType)]
    pub struct Row {
        pub id: String,
        pub label: Omittable<String>,
    }
    const BUDGET: SqlBudget = SqlBudget::scan(1000, 1 << 20, 1_000_000);
    static ROUTE_PLAN: SqlQuery<(), Row> = SqlQuery::new(
        "route",
        "SELECT _key AS id, label FROM parcels WHERE org='north' AND driver='alice' ORDER BY priority DESC, _key ASC LIMIT ALL",
        BUDGET,
    );
    static CANDIDATES_PLAN: SqlQuery<(), Row> = SqlQuery::new(
        "candidates",
        "SELECT _key AS id, label FROM parcels WHERE org='north' AND priority>=1 ORDER BY priority DESC LIMIT ALL",
        BUDGET,
    );
    #[query]
    pub fn route(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Row>> {
        ROUTE_PLAN.page(ctx, &())
    }
    #[query]
    pub fn candidates(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Row>> {
        CANDIDATES_PLAN.page(ctx, &())
    }
    #[mutation]
    pub fn seed(ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        for i in 0..103 {
            let key = format!("id-{i:03}");
            Parcels::set(
                ctx,
                &key,
                &Parcel {
                    org: "north".into(),
                    driver: if i % 3 == 0 { "karim" } else { "alice" }.into(),
                    priority: i % 5,
                    label: "private".into(),
                },
            )?;
        }
        Ok(())
    }
    pub static APP: App = App::new(&[
        &Parcels,
        &ROUTE_PLAN,
        &CANDIDATES_PLAN,
        &ROUTE,
        &CANDIDATES,
        &SEED,
    ]);
}
#[test]
fn prefer_ready_exact_plan_and_recheck_private_cursor_binding() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = Engine::new(GroupStore::create(dir.path().join("routes")).unwrap());
    let guest = NativeRuntime::new(&guest::APP);
    engine
        .deploy(
            b"db",
            "routes",
            [17; 32],
            &[],
            &guest.manifest().unwrap(),
            Box::new(guest),
        )
        .unwrap();
    let args = Value::Object(Default::default());
    let options = CallOptions {
        principal: Some(Principal::new("alice".into(), None, None).unwrap()),
        ..Default::default()
    };
    engine
        .invoke_mutation(
            b"db",
            "routes",
            "seed",
            &args,
            &MutationOptions {
                call: options.clone(),
                ..Default::default()
            },
        )
        .unwrap();
    let view = engine.reader().view().unwrap();
    let page = |name, position, expected_binding| {
        let auth = view.authorize(b"db", "routes", name, &args, &options)?;
        view.sql_page(
            b"db",
            &auth,
            &args,
            &options,
            SqlPageRequest {
                size: 7,
                position,
                expected_binding,
            },
        )
        .map(|(page, _)| page)
    };
    let numbered = page("route", SqlPagePosition::Numbered(u64::MAX), None).unwrap();
    assert_eq!(
        (numbered.total, numbered.effective_page, numbered.rows.len()),
        (Some(68), Some(10), 5)
    );
    assert!(
        numbered
            .rows
            .iter()
            .all(|r| !r.as_object().unwrap().contains_key("label"))
    );
    assert_eq!(
        page("candidates", SqlPagePosition::Numbered(1), None)
            .unwrap_err()
            .code,
        "SQL_PAGE_UNSUPPORTED"
    );
    let sequence = || SqlPagePosition::After {
        key: None,
        remaining: None,
    };
    let mut first = page("candidates", sequence(), None).unwrap();
    assert!(!first.exact_numbered);
    assert_eq!(first.remaining, None);
    let mut ids = Vec::new();
    loop {
        ids.extend(
            first
                .rows
                .into_iter()
                .map(|r| r.as_object().unwrap()["id"].as_str().unwrap().to_string()),
        );
        let Some(key) = first.next_key else {
            break;
        };
        let position = SqlPagePosition::After {
            key: Some(key),
            remaining: None,
        };
        first = page("candidates", position, Some(first.binding)).unwrap();
    }
    let mut expected = (0..103)
        .filter(|i| i % 3 != 0 && i % 5 != 0)
        .collect::<Vec<_>>();
    expected.sort_by_key(|i| (std::cmp::Reverse(i % 5), *i));
    assert_eq!(
        ids,
        expected
            .into_iter()
            .map(|i| format!("id-{i:03}"))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        page(
            "route",
            SqlPagePosition::After {
                key: Some(vec![254]),
                remaining: None
            },
            Some([0; 32])
        )
        .unwrap_err()
        .code,
        "cursor_restart"
    );
    assert_eq!(
        engine
            .invoke_query(b"db", "routes", "route", &args, &options)
            .unwrap_err()
            .code,
        "SQL_PAGE_REQUIRED"
    );
}
