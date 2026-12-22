use flower_protocol::{Revision, projection::*, request::QueryRequest};
use serde_json::{json, value::to_raw_value};

/// Refresh with UPDATE_FIXTURES=1 cargo test -p flower-protocol --test projection
#[test]
fn projection_fixtures() {
    let mut call = QueryRequest::new("demo", "routes", "route", json!({"driver":"Alice"}));
    call.credentials = Some(json!("test-token"));
    let mut request = Request {
        call,
        version: VERSION,
        projection_version: 1,
        cursor: None,
        limit: Some(1),
        live: false,
    };
    let mut cases = vec![json!({"request": request})];
    request.version += 1;
    cases.push(json!({"invalid_request": request}));
    let start = u64::MAX - 4;
    for (base, cursor, revision, value) in [
        (
            None,
            "page",
            start - 1, // The unscanned second stop disappears before continuation.
            Some(json!({"label":"One","note":null})),
        ),
        (Some("page"), "a", start, None),
        (Some("a"), "b", start + 1, Some(json!({"label":"One"}))),
        (Some("a"), "b2", start + 1, Some(json!({"label":"One"}))),
        (Some("b"), "c", start + 2, None),
        (Some("c"), "d", u64::MAX, None),
    ] {
        let changes = if matches!(cursor, "a" | "d") {
            Vec::new()
        } else {
            vec![("p1".into(), value.map(|row| to_raw_value(&row).unwrap()))]
        };
        let page = Page {
            version: VERSION,
            kind: if revision <= start {
                Kind::Bootstrap
            } else {
                Kind::Delta
            },
            base: base.map(str::to_string),
            cursor: cursor.into(),
            revision: Revision(revision),
            complete: cursor != "page",
            examined: changes.len(),
            changes,
        };
        let encoded = serde_json::to_string(&Reply::Page(page)).unwrap();
        let decoded: Page = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded.revision.0, revision);
        cases.push(json!({"response": decoded}));
    }
    cases.push(json!({"gap":{"held":"a","received":cases[6]["response"]}}));
    for reason in [Reset::Invalid, Reset::Scope, Reset::Retry, Reset::Expired] {
        cases.push(json!({"response":Reply::from(reason)}));
    }
    cases.push(json!({"response": Reply::Page(Page {
        version: VERSION,
        kind: Kind::Bootstrap,
        base: None,
        cursor: "fresh".into(),
        revision: Revision(u64::MAX),
        complete: true,
        changes: vec![],
        examined: 0,
    })}));
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/fixtures/projection-v1.json");
    let rows = cases.iter().map(ToString::to_string).collect::<Vec<_>>();
    let bytes = format!("[\n  {}\n]\n", rows.join(",\n  "));
    if std::env::var_os("UPDATE_FIXTURES").is_some() {
        std::fs::write(path, &bytes).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), bytes);
}
