use flower_client::client::{FlowerClient, RequestOptions};
use flower_client::error::FlowerError;
use flower_client::transport::{Credentials, TransportOptions};
use flower_client::watch::SubscribeOptions;
use serde::Deserialize;
use std::io::Write;
use std::time::Duration;

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Shop {
    id: (String, String),
    key: String,
    name: String,
    stock: u64,
    revenue: u64,
    tips: u64,
    orders: i64,
    baking: i64,
    ready: i64,
    delivered: i64,
    ordered_quantity: i64,
    delivered_quantity: i64,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let client = FlowerClient::builder(std::env::var("NATIVE_PROXY").unwrap())
        .credentials(Credentials::token(
            std::env::var("FLOWER_TEST_BEARER").unwrap(),
        ))
        .transport_options(TransportOptions::proxy())
        .build()
        .unwrap();
    let args = serde_json::json!(["garden", "store-0"]);
    let mut watch = client.subscribe::<Shop>(
        "sdk",
        "pizza",
        "pizza.shop",
        &args,
        &SubscribeOptions::default(),
    );
    for (phase, reset, tips) in [
        ("initial", true, 0),
        ("patched", false, 1),
        ("reopened", true, 1),
    ] {
        let event = tokio::time::timeout(Duration::from_secs(15), watch.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(event.reset, reset);
        let oracle = client
            .query::<_, Shop>(
                "sdk",
                "pizza",
                "pizza.shop",
                &args,
                &RequestOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(event.value, oracle.value);
        assert_eq!(event.value.tips, tips);
        println!(
            "{}",
            serde_json::json!({"phase":phase,"tips":event.value.tips,"reset":event.reset,"revision":event.revision})
        );
        std::io::stdout().flush().unwrap();
    }
    let failure = tokio::time::timeout(Duration::from_secs(80), watch.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    match failure {
        FlowerError::Http(problem) => {
            assert!(
                problem.status == 401 || problem.status == 403,
                "{problem:?}"
            );
            println!(
                "{}",
                serde_json::json!({"phase":"refused","status":problem.status,"code":problem.code})
            );
        }
        other => panic!("expected terminal authorization refusal: {other:?}"),
    }
    assert!(watch.next().await.is_none());
}
