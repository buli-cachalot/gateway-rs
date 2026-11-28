use bytes::Bytes;
use http::{HeaderName, HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as ServerBuilder;
use serde_json::json;
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;

pub struct MockState {
    pub instance_id: String,
    pub service_name: String,
    pub delay_ms: AtomicU64,
    pub handled_requests: AtomicU64,
    pub fail_enabled: AtomicBool,
}

impl MockState {
    pub fn new(
        instance_id: impl Into<String>,
        service_name: impl Into<String>,
        initial_delay_ms: u64,
    ) -> Self {
        Self {
            instance_id: instance_id.into(),
            service_name: service_name.into(),
            delay_ms: AtomicU64::new(initial_delay_ms),
            handled_requests: AtomicU64::new(0),
            fail_enabled: AtomicBool::new(false),
        }
    }
}

fn json_response(status: StatusCode, instance_id: &str, body: serde_json::Value) -> Response<Full<Bytes>> {
    let mut resp = Response::new(Full::new(Bytes::from(body.to_string())));
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    if let Ok(val) = HeaderValue::from_str(instance_id) {
        resp.headers_mut()
            .insert(HeaderName::from_static("x-upstream-instance"), val);
    }
    resp
}

fn parse_query(query: Option<&str>) -> HashMap<String, String> {
    query
        .unwrap_or_default()
        .split('&')
        .filter(|part| !part.is_empty())
        .filter_map(|part| {
            let (k, v) = part.split_once('=')?;
            Some((k.to_string(), v.to_string()))
        })
        .collect()
}

pub async fn handle_request(
    req: Request<Incoming>,
    state: Arc<MockState>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let params = parse_query(req.uri().query());

    if path == "/health" {
        let failed = state.fail_enabled.load(Ordering::Acquire);
        let status = if failed {
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            StatusCode::OK
        };
        return Ok(json_response(
            status,
            &state.instance_id,
            json!({
                "status": if failed { "unhealthy" } else { "healthy" },
                "instance_id": state.instance_id,
                "service_name": state.service_name,
            }),
        ));
    }

    if path == "/admin/delay" && method == Method::POST {
        let Some(ms) = params.get("ms").and_then(|v| v.parse::<u64>().ok()) else {
            return Ok(json_response(
                StatusCode::BAD_REQUEST,
                &state.instance_id,
                json!({ "error": "missing or invalid 'ms' query parameter" }),
            ));
        };
        state.delay_ms.store(ms, Ordering::Release);
        return Ok(json_response(
            StatusCode::OK,
            &state.instance_id,
            json!({
                "instance_id": state.instance_id,
                "delay_ms": ms,
            }),
        ));
    }

    if path == "/admin/fail" && method == Method::POST {
        let Some(enabled) = params.get("enabled").and_then(|v| v.parse::<bool>().ok()) else {
            return Ok(json_response(
                StatusCode::BAD_REQUEST,
                &state.instance_id,
                json!({ "error": "missing or invalid 'enabled' query parameter (true|false)" }),
            ));
        };
        state.fail_enabled.store(enabled, Ordering::Release);
        return Ok(json_response(
            StatusCode::OK,
            &state.instance_id,
            json!({
                "instance_id": state.instance_id,
                "fail_enabled": enabled,
            }),
        ));
    }

    if path == "/admin/state" {
        return Ok(json_response(
            StatusCode::OK,
            &state.instance_id,
            json!({
                "instance_id": state.instance_id,
                "service_name": state.service_name,
                "delay_ms": state.delay_ms.load(Ordering::Acquire),
                "fail_enabled": state.fail_enabled.load(Ordering::Acquire),
                "handled_requests": state.handled_requests.load(Ordering::Acquire),
            }),
        ));
    }

    let delay_ms = state.delay_ms.load(Ordering::Acquire);
    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }

    if state.fail_enabled.load(Ordering::Acquire) {
        return Ok(json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &state.instance_id,
            json!({
                "error": "simulated_failure",
                "instance_id": state.instance_id,
                "service_name": state.service_name,
            }),
        ));
    }

    let count = state.handled_requests.fetch_add(1, Ordering::Relaxed) + 1;
    Ok(json_response(
        StatusCode::OK,
        &state.instance_id,
        json!({
            "instance_id": state.instance_id,
            "service_name": state.service_name,
            "method": method.as_str(),
            "path": path,
            "delay_ms": delay_ms,
            "handled_requests": count,
        }),
    ))
}

pub async fn serve_mock_listener(
    listener: TcpListener,
    state: Arc<MockState>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    loop {
        tokio::select! {
            accept_res = listener.accept() => {
                let (stream, _) = match accept_res {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::error!(error = %err, "mock-service accept error");
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let st = state.clone();
                let mut conn_shutdown = shutdown_rx.clone();

                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req| handle_request(req, st.clone()));
                    let builder = ServerBuilder::new(TokioExecutor::new());
                    let conn = builder.serve_connection(io, svc);
                    tokio::pin!(conn);

                    tokio::select! {
                        res = &mut conn => {
                            if let Err(err) = res {
                                tracing::debug!(error = %err, "mock connection closed");
                            }
                        }
                        _ = conn_shutdown.changed() => {
                            if *conn_shutdown.borrow() {
                                conn.as_mut().graceful_shutdown();
                                let _ = conn.await;
                            }
                        }
                    }
                });
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    tracing::info!("mock-service shutting down");
                    break;
                }
            }
        }
    }
    Ok(())
}
