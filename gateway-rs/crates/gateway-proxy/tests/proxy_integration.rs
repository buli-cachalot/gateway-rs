use bytes::Bytes;
use chrono::Utc;
use gateway_core::{
    ApiKeyRecord, GatewayConfigSnapshot, GatewayRuntime, LbStrategy, RateLimitKeyBy,
    RateLimitPolicy, RateLimitScope, Route, Upstream, UpstreamNode, api_key_prefix, hash_api_key,
};
use gateway_proxy::{serve_data_plane_listener, spawn_health_checker};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as ServerBuilder;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;
use uuid::Uuid;

struct MockUpstream {
    addr: SocketAddr,
    fail_health: Arc<AtomicBool>,
}

async fn spawn_mock_upstream(name: &'static str) -> MockUpstream {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let fail_health = Arc::new(AtomicBool::new(false));
    let fail_flag = fail_health.clone();

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let flag = fail_flag.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let is_failed = flag.load(Ordering::Acquire);
                    let path = req.uri().path().to_string();
                    async move {
                        if path == "/health" {
                            let status = if is_failed {
                                StatusCode::SERVICE_UNAVAILABLE
                            } else {
                                StatusCode::OK
                            };
                            let mut resp = Response::new(Full::new(Bytes::from(name)));
                            *resp.status_mut() = status;
                            return Ok::<_, Infallible>(resp);
                        }
                        let body = format!("{{\"upstream\":\"{name}\",\"path\":\"{path}\"}}");
                        let resp = Response::new(Full::new(Bytes::from(body)));
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = ServerBuilder::new(TokioExecutor::new())
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });

    MockUpstream { addr, fail_health }
}

async fn start_test_gateway(
    snapshot: GatewayConfigSnapshot,
) -> (
    SocketAddr,
    Arc<GatewayRuntime>,
    watch::Sender<bool>,
    Client<HttpConnector, Empty<Bytes>>,
) {
    let runtime = Arc::new(GatewayRuntime::new("gw-test-1", snapshot));
    runtime.set_ready(true);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = watch::channel(false);

    let rt_proxy = runtime.clone();
    let rx_proxy = rx.clone();
    tokio::spawn(async move {
        let _ = serve_data_plane_listener(listener, rt_proxy, rx_proxy).await;
    });

    spawn_health_checker(runtime.clone(), rx);

    let client = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    (addr, runtime, tx, client)
}

#[tokio::test]
async fn gateway_routes_authenticates_rate_limits_and_fails_over() {
    let up1 = spawn_mock_upstream("up-1").await;
    let up2 = spawn_mock_upstream("up-2").await;

    let now = Utc::now();
    let upstream_id = Uuid::new_v4();
    let upstream = Upstream {
        id: upstream_id,
        name: "mock-pool".to_string(),
        lb_strategy: LbStrategy::WeightedRoundRobin,
        health_check_path: "/health".to_string(),
        health_check_interval_ms: 200,
        health_check_timeout_ms: 500,
        unhealthy_threshold: 2,
        healthy_threshold: 2,
        created_at: now,
        updated_at: now,
    };

    let nodes = vec![
        UpstreamNode {
            id: Uuid::new_v4(),
            upstream_id,
            address: format!("http://{}", up1.addr),
            weight: 1,
            enabled: true,
            created_at: now,
        },
        UpstreamNode {
            id: Uuid::new_v4(),
            upstream_id,
            address: format!("http://{}", up2.addr),
            weight: 1,
            enabled: true,
            created_at: now,
        },
    ];

    let rl_policy_id = Uuid::new_v4();
    let rl_policy = RateLimitPolicy {
        id: rl_policy_id,
        name: "tight-limit".to_string(),
        requests_per_second: 2,
        burst_size: 2,
        key_by: RateLimitKeyBy::Ip,
        scope: RateLimitScope::PerInstance,
        created_at: now,
        updated_at: now,
    };

    let route_public = Route {
        id: Uuid::new_v4(),
        name: "public".to_string(),
        path_prefix: "/api/public".to_string(),
        strip_prefix: true,
        upstream_id,
        rate_limit_policy_id: None,
        require_api_key: false,
        timeout_ms: 3000,
        priority: 0,
        enabled: true,
        created_at: now,
        updated_at: now,
    };

    let route_protected = Route {
        id: Uuid::new_v4(),
        name: "protected".to_string(),
        path_prefix: "/api/protected".to_string(),
        strip_prefix: true,
        upstream_id,
        rate_limit_policy_id: None,
        require_api_key: true,
        timeout_ms: 3000,
        priority: 0,
        enabled: true,
        created_at: now,
        updated_at: now,
    };

    let route_limited = Route {
        id: Uuid::new_v4(),
        name: "limited".to_string(),
        path_prefix: "/api/limited".to_string(),
        strip_prefix: true,
        upstream_id,
        rate_limit_policy_id: Some(rl_policy_id),
        require_api_key: false,
        timeout_ms: 3000,
        priority: 0,
        enabled: true,
        created_at: now,
        updated_at: now,
    };

    let raw_key = "test-secret-key-999";
    let api_key = ApiKeyRecord {
        id: Uuid::new_v4(),
        key_prefix: api_key_prefix(raw_key),
        key_hash: hash_api_key(raw_key),
        client_name: "integration-client".to_string(),
        rate_limit_policy_id: None,
        enabled: true,
        created_at: now,
    };

    let snapshot = GatewayConfigSnapshot::build(
        1,
        1,
        vec![route_public, route_protected, route_limited],
        vec![upstream],
        nodes,
        vec![rl_policy],
        vec![api_key],
    );

    let (gw_addr, _runtime, shutdown_tx, client) = start_test_gateway(snapshot).await;

    // 1. Public route with strip_prefix + headers
    let req = Request::get(format!("http://{gw_addr}/api/public/hello"))
        .body(Empty::<Bytes>::new())
        .unwrap();
    let resp = client.request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get("x-gateway-instance")
            .unwrap()
            .to_str()
            .unwrap(),
        "gw-test-1"
    );
    assert!(resp.headers().contains_key("x-request-id"));
    assert!(resp.headers().contains_key("x-upstream-node"));
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let body_str = String::from_utf8(body.to_vec()).unwrap();
    assert!(body_str.contains("\"path\":\"/hello\""));

    // 2. Protected route: 401 without key, 200 with key
    let req_unauth = Request::get(format!("http://{gw_addr}/api/protected/data"))
        .body(Empty::<Bytes>::new())
        .unwrap();
    let resp_unauth = client.request(req_unauth).await.unwrap();
    assert_eq!(resp_unauth.status(), StatusCode::UNAUTHORIZED);

    let req_auth = Request::get(format!("http://{gw_addr}/api/protected/data"))
        .header("x-api-key", raw_key)
        .body(Empty::<Bytes>::new())
        .unwrap();
    let resp_auth = client.request(req_auth).await.unwrap();
    assert_eq!(resp_auth.status(), StatusCode::OK);

    // 3. Rate-limited route: burst=2, 3rd immediate request -> 429 + Retry-After
    for expected in [StatusCode::OK, StatusCode::OK, StatusCode::TOO_MANY_REQUESTS] {
        let req_rl = Request::get(format!("http://{gw_addr}/api/limited/ping"))
            .body(Empty::<Bytes>::new())
            .unwrap();
        let resp_rl = client.request(req_rl).await.unwrap();
        assert_eq!(resp_rl.status(), expected);
        assert!(resp_rl.headers().contains_key("x-ratelimit-limit"));
        if expected == StatusCode::TOO_MANY_REQUESTS {
            assert!(resp_rl.headers().contains_key("retry-after"));
        }
    }

    // 4. Active health check failover: break up1, wait for 2 health checks -> all traffic goes to up2
    up1.fail_health.store(true, Ordering::Release);
    tokio::time::sleep(Duration::from_millis(1200)).await;

    let up2_addr = format!("http://{}", up2.addr);
    for _ in 0..4 {
        let req_fo = Request::get(format!("http://{gw_addr}/api/public/failover"))
            .body(Empty::<Bytes>::new())
            .unwrap();
        let resp_fo = client.request(req_fo).await.unwrap();
        assert_eq!(resp_fo.status(), StatusCode::OK);
        assert_eq!(
            resp_fo
                .headers()
                .get("x-upstream-node")
                .unwrap()
                .to_str()
                .unwrap(),
            up2_addr
        );
    }

    let _ = shutdown_tx.send(true);
}
