use flower_client::{
    RequestOptions,
    pagination::{CursorMode, PageState},
    testing::{MockReply, MockTransport},
    watch::WatchOptions,
};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Debug, PartialEq, Deserialize)]
struct Parcel {
    id: String,
    priority: u32,
    label: String,
}

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/sql-pagination.json")).unwrap()
}

fn frame(mut response: Value, id: u64) -> String {
    let revision = response
        .as_object_mut()
        .unwrap()
        .remove("revision")
        .unwrap();
    let history = response.as_object_mut().unwrap().remove("history").unwrap();
    format!(
        "event: snapshot\ndata: {}\n\n",
        json!({ "id":id, "value":response, "revision":revision,"history":history })
    )
}

#[tokio::test]
async fn common_moving_priority_fixture_and_safe_refusals() {
    let f = fixture();
    // Parcel d moves from priority 3 to priority 0 before the continuation.
    let mock = MockTransport::scripted([
        MockReply::json(200, &f["open"]),
        MockReply::json(200, &f["after_move"]),
        MockReply::json(410, &f["expired"]["body"]),
        MockReply::json(409, &f["restart"]["body"]),
        MockReply::json(200, &f["empty"]),
    ]);
    let pages = mock
        .client()
        .sql_pages::<Parcel>(
            "dispatch",
            "parcels",
            "route",
            &json!({"driver":"Alice","org":"north"}),
        )
        .unwrap();
    let opts = RequestOptions::default();
    let first = pages
        .after(CursorMode::Moving, 2, None, &opts)
        .await
        .unwrap();
    let ids = |rows: &[Parcel]| rows.iter().map(|r| r.id.clone()).collect::<Vec<_>>();
    assert_eq!(ids(&first.rows), ["a", "b"]);
    let second = pages
        .after(CursorMode::Moving, 2, first.cursor.as_deref(), &opts)
        .await
        .unwrap();
    assert_eq!(ids(&second.rows), ["c"]);
    assert!(second.done);
    assert_eq!(mock.requests()[1].json()["cursor"], f["open"]["cursor"]);
    for code in ["cursor_expired", "cursor_restart"] {
        let err = pages
            .after(CursorMode::Export, 2, first.cursor.as_deref(), &opts)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Some(code));
    }
    let empty = pages.numbered(2, 7, &opts).await.unwrap();
    assert_eq!(
        (
            empty.window.total,
            empty.window.page,
            empty.window.page_count
        ),
        (0, 1, 0)
    );
    assert!(!empty.window.has_previous && !empty.window.has_next);
}

#[tokio::test]
async fn clamped_watch_reopens_at_effective_page_and_discards_previous_lane() {
    let f = fixture();
    let (one, source) = MockReply::event_stream(&frame(f["page2"].clone(), 1));
    let (two, source2) = MockReply::event_stream(&frame(f["after_delete"].clone(), 1));
    let mock = MockTransport::scripted([one, two]);
    let query = mock
        .client()
        .sql_pages::<Parcel>("dispatch", "parcels", "route", &json!({}))
        .unwrap();
    let mut watch = query.watch(2, 9, WatchOptions::default()).unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    let PageState::Live(p) = watch.next().await else {
        panic!("expected first page")
    };
    assert_eq!(p.window.page, 2);
    assert!(!source.open());
    let PageState::Live(p) = watch.next().await else {
        panic!("expected second page")
    };
    assert_eq!(p.window.page, 1);
    let requests = mock.requests();
    assert_eq!(requests[0].path, "/v1/watch-page");
    assert_eq!(requests[0].json()["page"], 9);
    assert_eq!(requests[1].json()["page"], 2);
    assert!(!source2.open());
    watch.cancel();
    assert!(matches!(watch.next().await, PageState::Closed));
}

#[tokio::test]
async fn retired_streams_and_changed_provider_never_deliver_cached_windows() {
    use flower_client::Credentials;
    use std::sync::{Arc, Mutex};

    let f = fixture();
    let (one, source) = MockReply::event_stream(&frame(f["page1"].clone(), 1));
    let (two, source2) = MockReply::event_stream(&frame(f["page2"].clone(), 1));
    let mock = MockTransport::scripted([one, two]);
    let owner = Arc::new(Mutex::new("Alice".to_owned()));
    let provider = owner.clone();
    let query = mock
        .client()
        .sql_pages::<Parcel>("dispatch", "parcels", "route", &json!({}))
        .unwrap();
    let mut watch = query
        .watch(
            2,
            1,
            WatchOptions {
                credentials: Some(Credentials::from_fn(move || {
                    Some(provider.lock().unwrap().clone())
                })),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    assert!(matches!(watch.next().await, PageState::Live(_)));
    let mut future = f["page1"].clone();
    future["revision"] = 900.into();
    assert!(source.push(&frame(future, 2)));
    watch.go_to(2).unwrap();
    assert!(!source.open());
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    let PageState::Live(current) = watch.next().await else {
        panic!("expected page two")
    };
    assert_eq!(current.version.revision, 20);
    assert_eq!(current.window.page, 2);
    *owner.lock().unwrap() = "Karim".into();
    assert!(source2.push(&frame(f["page2"].clone(), 2)));
    assert!(matches!(watch.next().await, PageState::Denied(_)));
    assert!(!source2.open());
    assert!(matches!(watch.next().await, PageState::Closed));
}

#[tokio::test]
async fn missing_patch_base_announces_sync_and_reopens_a_full_window() {
    let f = fixture();
    let (one, lane) = MockReply::event_stream(&frame(f["page1"].clone(), 1));
    let (two, _keep) = MockReply::event_stream(&frame(f["page1"].clone(), 1));
    let mock = MockTransport::scripted([one, two]);
    let query = mock
        .client()
        .sql_pages::<Parcel>("dispatch", "parcels", "route", &json!({}))
        .unwrap();
    let mut watch = query.watch(2, 1, WatchOptions::default()).unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    assert!(matches!(watch.next().await, PageState::Live(_)));
    lane.push("event: patch\ndata: {\"id\":5,\"base\":4,\"revision\":21,\"patch\":[]}\n\n");
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    assert!(!lane.open());
    assert!(matches!(watch.next().await, PageState::Live(_)));
}

#[tokio::test]
async fn page_rows_preserve_binary64_extremes_while_revision_remains_an_exact_u64() {
    use flower_client::testing::MockBody;
    let numbers = [f64::MAX, f64::from_bits(1), -0.0, 0.1, 9007199254740994.0];
    let encoded = numbers
        .iter()
        .map(f64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let mut reply = MockReply::json(200, &Value::Null);
    reply.body=MockBody::Full(format!(
        r#"{{"revision":18446744073709551615,"history":{{"group":"g","incarnation":"7"}},"rows":[{encoded}],"done":true,"cursor":null}}"#
    ).into_bytes());
    let pages = MockTransport::scripted([reply])
        .client()
        .sql_pages::<f64>("db", "m", "f", &json!({}))
        .unwrap();
    let page = pages
        .after(CursorMode::Export, 25, None, &RequestOptions::default())
        .await
        .unwrap();
    assert_eq!(page.version.revision, u64::MAX);
    assert_eq!(
        page.rows.iter().map(|n| n.to_bits()).collect::<Vec<_>>(),
        numbers.map(f64::to_bits)
    );
}

#[tokio::test]
async fn a_new_history_can_restart_its_revision_and_cancel_releases_the_waiting_read() {
    let f = fixture();
    let (one, lane) = MockReply::event_stream(&frame(f["page1"].clone(), 1));
    let mock = MockTransport::scripted([one]);
    let query = mock
        .client()
        .sql_pages::<Parcel>("dispatch", "parcels", "route", &json!({}))
        .unwrap();
    let cancel = flower_client::CancellationToken::new();
    let mut watch = query
        .watch(
            2,
            1,
            WatchOptions {
                cancel: Some(cancel.clone()),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    assert!(matches!(watch.next().await, PageState::Live(_)));
    let mut reset = f["page1"].clone();
    reset["revision"] = 0.into();
    reset["history"]["incarnation"] = "8".into();
    lane.push(&frame(reset, 2));
    let PageState::Live(reset) = watch.next().await else {
        panic!("expected fresh history")
    };
    assert_eq!(reset.version.revision, 0);
    assert_eq!(reset.version.history.incarnation.0, 8);
    let cancel_read = async move {
        tokio::task::yield_now().await;
        cancel.cancel()
    };
    let (state, ()) = tokio::join!(watch.next(), cancel_read);
    assert!(matches!(state, PageState::Closed));
    assert!(!lane.open());
}
