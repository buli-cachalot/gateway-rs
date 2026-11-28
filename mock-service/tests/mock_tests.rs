use bytes::Bytes;
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Empty};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use mock_service::{MockState, serve_mock_listener};
use serde_json::Value;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::watch;

#[tokio::test]
async fn mock_service_health_delay_fail_and_echo() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(MockState::new("mock-test-1", "orders", 0));
    let (tx, rx) = watch::channel(false);

    tokio::spawn(async move {
        let _ = serve_mock_listener(listener, state, rx).await;
    });

    let client: Client<HttpConnector, Empty<Bytes>> =
        Client::builder(TokioExecutor::new()).build(HttpConnector::new());

    // Health check OK
    let resp = client
        .request(
            Request::get(format!("http://{addr}/health"))
                .body(Empty::<Bytes>::new())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get("x-upstream-instance")
            .unwrap()
            .to_str()
            .unwrap(),
        "mock-test-1"
    );

    // Echo endpoint
    let resp = client
        .request(
            Request::get(format!("http://{addr}/items/42"))
                .body(Empty::<Bytes>::new())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["instance_id"], "mock-test-1");
    assert_eq!(json["path"], "/items/42");
    assert_eq!(json["handled_requests"], 1);

    // Set delay
    let resp = client
        .request(
            Request::post(format!("http://{addr}/admin/delay?ms=25"))
                .body(Empty::<Bytes>::new())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Enable failure -> /health and normal routes return 503
    let resp = client
        .request(
            Request::post(format!("http://{addr}/admin/fail?enabled=true"))
                .body(Empty::<Bytes>::new())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let health_fail = client
        .request(
            Request::get(format!("http://{addr}/health"))
                .body(Empty::<Bytes>::new())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health_fail.status(), StatusCode::SERVICE_UNAVAILABLE);

    let echo_fail = client
        .request(
            Request::get(format!("http://{addr}/items"))
                .body(Empty::<Bytes>::new())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(echo_fail.status(), StatusCode::SERVICE_UNAVAILABLE);

    let _ = tx.send(true);
}
