//! Logical SQL equality over the two physical JSON encodings of numeric zero.
use super::{Fixture, NativeRuntime, Value, ids};
use flower_sdk::{CollectionRef, ReadCtx, SqlBudget, SqlEndpoint, prelude::*};

#[derive(FlowerType)]
pub struct Sample {
    label: String,
    x: f64,
    y: f64,
}

#[collection(name = "numbers", key = f64, value = Sample, index(name = "by_xy", fields(x, y)))]
pub struct Numbers;
#[collection(name = "pairs", key = (f64, f64), value = Sample)]
pub struct Pairs;
type Four = (f64, f64, f64, f64);
#[collection(name = "wide", key = (Four, Four, Four, Four), value = Sample)]
pub struct Wide;

static SQL: SqlEndpoint = SqlEndpoint::new(
    "indexed",
    &[Numbers::NAME, Pairs::NAME, Wide::NAME],
    SqlBudget::new(4, 20_000, 40_000),
)
.require_index();

#[mutation]
pub fn put(ctx: &mut MutationCtx<'_, '_>, table: String, key: Value, row: Sample) -> Result<()> {
    ctx.set(CollectionRef::local(&table), &key, row.encode()?)
}

#[derived]
pub fn matches(ctx: &mut DerivedCtx<'_, '_>, statement: String, key: Value) -> Result<Vec<Value>> {
    SQL.run(
        ctx,
        &statement,
        &Value::Object([(String::from("key"), key)].into()),
    )
}

#[query]
pub fn read(ctx: &mut QueryCtx<'_, '_>, statement: String, key: Value) -> Result<Value> {
    ctx.get_derived("", "matches", &MatchesArgs { statement, key }.encode()?)
}

static APP: App = App::new(&[&Numbers, &Pairs, &Wide, &SQL, &PUT, &MATCHES, &READ]);

fn find(f: &Fixture, table: &str, predicate: &str, key: Value) -> Result<Value> {
    let statement =
        format!("SELECT label AS id FROM {table} WHERE {predicate} ORDER BY label LIMIT 4");
    f.query("read", ReadArgs { statement, key }.encode()?)
}

fn seed(f: &mut Fixture, table: &str, key: Value, label: &str, x: f64, y: f64) {
    let row = Sample {
        label: label.into(),
        x,
        y,
    };
    f.mutate(
        "put",
        PutArgs {
            table: table.into(),
            key,
            row,
        }
        .encode()
        .unwrap(),
    )
    .unwrap();
}

#[test]
fn signed_zero_points_and_buckets_observe_absent_aliases_and_share_the_candidate_budget() {
    let mut f = Fixture::with_app(
        "signed-zero",
        NativeRuntime::new(&APP).manifest().unwrap(),
        &APP,
    );
    let point = |f: &Fixture, n| find(f, "numbers", "_key = :key", Value::Number(n)).unwrap();
    let bucket = |f: &Fixture, n| find(f, "numbers", "x = :key AND y = :key", Value::Number(n));
    assert!(ids(&point(&f, 0.0)).is_empty());
    assert!(ids(&bucket(&f, 0.0).unwrap()).is_empty());
    seed(&mut f, "numbers", Value::Number(-0.0), "a", -0.0, -0.0);
    assert_eq!(ids(&point(&f, 0.0)), ["a"]);
    assert_eq!(ids(&bucket(&f, 0.0).unwrap()), ["a"]);
    seed(&mut f, "numbers", Value::Number(0.0), "b", 0.0, 0.0);
    seed(&mut f, "numbers", Value::Number(1.0), "c", -0.0, 0.0);
    seed(&mut f, "numbers", Value::Number(2.0), "d", 0.0, -0.0);
    for sign in [-0.0, 0.0] {
        assert_eq!(ids(&point(&f, sign)), ["a", "b"]);
        assert_eq!(ids(&bucket(&f, sign).unwrap()), ["a", "b", "c", "d"]);
    }
    seed(&mut f, "numbers", Value::Number(3.0), "e", 0.0, -0.0);
    assert_eq!(bucket(&f, 0.0).unwrap_err().code, flower_sql::SQL_BUDGET);
}

#[test]
fn tuple_zero_aliases_are_complete_and_exponential_expansion_is_bounded() {
    let mut f = Fixture::with_app(
        "tuple-zero",
        NativeRuntime::new(&APP).manifest().unwrap(),
        &APP,
    );
    let key = (0.0_f64, -0.0_f64).encode().unwrap();
    let point = |f: &Fixture| find(f, "pairs", "_key = :key", key.clone()).unwrap();
    assert!(ids(&point(&f)).is_empty());
    for (x, y, label) in [
        (-0.0_f64, -0.0_f64, "a"),
        (-0.0, 0.0, "b"),
        (0.0, -0.0, "c"),
        (0.0, 0.0, "d"),
    ] {
        seed(&mut f, "pairs", (x, y).encode().unwrap(), label, x, y);
    }
    assert_eq!(ids(&point(&f)), ["a", "b", "c", "d"]);
    let four = (0.0_f64, 0.0_f64, 0.0_f64, 0.0_f64);
    let wide_key = (four, four, four, four).encode().unwrap();
    assert_eq!(
        find(&f, "wide", "_key = :key", wide_key).unwrap_err().code,
        flower_sql::SQL_BUDGET
    );
}
