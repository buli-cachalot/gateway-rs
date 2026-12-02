use crate::pipeline::{
    BoxError, BoxFuture, GatewayBody, MatchedRequestContext, PeerAddr, extract_client_ip,
    json_error_response,
};
use bytes::Bytes;
use gateway_core::{GatewayRuntime, NodeGuard};
use http::{HeaderName, HeaderValue, Request, Response, StatusCode, Uri};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Body, Incoming};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use std::borrow::Cow;
use std::convert::Infallible;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tower::Service;

const MAX_REQUEST_BODY_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone)]
pub struct ProxyService {
    runtime: Arc<GatewayRuntime>,
    client: Client<HttpConnector, Full<Bytes>>,
}

impl ProxyService {
    pub fn new(runtime: Arc<GatewayRuntime>) -> Self {
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        connector.set_connect_timeout(Some(Duration::from_secs(3)));

        let client = Client::builder(TokioExecutor::new())
            .pool_idle_timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(256)
            .build(connector);

        Self { runtime, client }
    }
}

impl Service<Request<Incoming>> for ProxyService {
    type Response = Response<GatewayBody>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: Request<Incoming>) -> Self::Future {
        let runtime = self.runtime.clone();
        let client = self.client.clone();

        Box::pin(async move {
            let client_ip = extract_client_ip(&req);
            let ctx = match req.extensions().get::<MatchedRequestContext>().cloned() {
                Some(ctx) => ctx,
                None => {
                    return Ok(json_error_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "missing_context",
                        "Routing context missing in proxy service",
                    ));
                }
            };

            let (parts, body) = req.into_parts();
            let body_bytes = if body.is_end_stream() {
                Bytes::new()
            } else {
                let limited = Limited::new(body, MAX_REQUEST_BODY_BYTES);
                match limited.collect().await {
                    Ok(collected) => collected.to_bytes(),
                    Err(_) => {
                        return Ok(json_error_response(
                            StatusCode::PAYLOAD_TOO_LARGE,
                            "payload_too_large",
                            "Request body exceeds 4 MiB gateway limit",
                        ));
                    }
                }
            };

            let forward_path_and_query = build_forward_path_and_query(
                parts.uri.path(),
                parts.uri.query(),
                &ctx.route.path_prefix,
                ctx.route.strip_prefix,
            );

            let first_guard = match runtime.lb_registry.select_node(ctx.route.upstream_id, None) {
                Some(g) => g,
                None => {
                    runtime.metrics.record_upstream_error();
                    return Ok(json_error_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "no_healthy_upstreams",
                        "No healthy upstream nodes available",
                    ));
                }
            };

            let first_node_id = first_guard.node_id();
            let timeout = Duration::from_millis(ctx.route.timeout_ms.max(100));

            match execute_upstream_attempt(
                &client,
                &parts,
                &body_bytes,
                &forward_path_and_query,
                &client_ip,
                first_guard,
                timeout,
            )
            .await
            {
                Ok(resp) => {
                    if resp.status().is_server_error() {
                        runtime.metrics.record_upstream_error();
                    }
                    Ok(resp)
                }
                Err(AttemptFailure::Transport(_err)) => {
                    let Some(retry_guard) = runtime
                        .lb_registry
                        .select_node(ctx.route.upstream_id, Some(first_node_id))
                    else {
                        runtime.metrics.record_upstream_error();
                        return Ok(json_error_response(
                            StatusCode::BAD_GATEWAY,
                            "upstream_unreachable",
                            "Upstream connection failed and no fallback node is available",
                        ));
                    };

                    match execute_upstream_attempt(
                        &client,
                        &parts,
                        &body_bytes,
                        &forward_path_and_query,
                        &client_ip,
                        retry_guard,
                        timeout,
                    )
                    .await
                    {
                        Ok(resp) => {
                            if resp.status().is_server_error() {
                                runtime.metrics.record_upstream_error();
                            }
                            Ok(resp)
                        }
                        Err(AttemptFailure::Timeout) => {
                            runtime.metrics.record_upstream_error();
                            Ok(json_error_response(
                                StatusCode::GATEWAY_TIMEOUT,
                                "upstream_timeout",
                                "Upstream server timed out",
                            ))
                        }
                        Err(AttemptFailure::Transport(msg)) => {
                            runtime.metrics.record_upstream_error();
                            Ok(json_error_response(
                                StatusCode::BAD_GATEWAY,
                                "upstream_unreachable",
                                &format!("Upstream connection failed: {msg}"),
                            ))
                        }
                    }
                }
                Err(AttemptFailure::Timeout) => {
                    runtime.metrics.record_upstream_error();
                    Ok(json_error_response(
                        StatusCode::GATEWAY_TIMEOUT,
                        "upstream_timeout",
                        "Upstream server timed out",
                    ))
                }
            }
        })
    }
}

enum AttemptFailure {
    Timeout,
    Transport(String),
}

async fn execute_upstream_attempt(
    client: &Client<HttpConnector, Full<Bytes>>,
    parts: &http::request::Parts,
    body_bytes: &Bytes,
    forward_path_and_query: &str,
    client_ip: &str,
    guard: NodeGuard,
    timeout: Duration,
) -> Result<Response<GatewayBody>, AttemptFailure> {
    let base_url = guard.base_url();
    let mut target_url = String::with_capacity(base_url.len() + forward_path_and_query.len());
    target_url.push_str(base_url);
    target_url.push_str(forward_path_and_query);

    let target_uri: Uri = target_url
        .parse()
        .map_err(|e| AttemptFailure::Transport(format!("invalid upstream uri: {e}")))?;

    let mut out_req = Request::builder()
        .method(parts.method.clone())
        .uri(target_uri);

    if let Some(headers) = out_req.headers_mut() {
        for (name, value) in &parts.headers {
            if is_hop_by_hop(name.as_str()) || name == http::header::HOST {
                continue;
            }
            headers.append(name, value.clone());
        }

        if let Some(authority) = guard.authority()
            && let Ok(host_val) = HeaderValue::from_str(authority)
        {
            headers.insert(http::header::HOST, host_val);
        }

        if parts.extensions.get::<PeerAddr>().is_some() || parts.headers.contains_key("x-forwarded-for")
        {
            match parts.headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
                Some(existing) if !existing.is_empty() => {
                    let xff = format!("{existing}, {client_ip}");
                    if let Ok(val) = HeaderValue::from_str(&xff) {
                        headers.insert(HeaderName::from_static("x-forwarded-for"), val);
                    }
                }
                _ => {
                    if let Ok(val) = HeaderValue::from_str(client_ip) {
                        headers.insert(HeaderName::from_static("x-forwarded-for"), val);
                    }
                }
            }
        }
    }

    let request = out_req
        .body(Full::new(body_bytes.clone()))
        .map_err(|e| AttemptFailure::Transport(format!("failed building upstream request: {e}")))?;

    let started = Instant::now();
    match tokio::time::timeout(timeout, client.request(request)).await {
        Ok(Ok(upstream_resp)) => {
            let elapsed_us = started.elapsed().as_micros() as u64;
            let is_5xx = upstream_resp.status().is_server_error();
            let node_addr = guard.address().to_string();
            guard.finish(elapsed_us, is_5xx);

            let (mut resp_parts, resp_body) = upstream_resp.into_parts();
            strip_hop_by_hop(&mut resp_parts.headers);
            if let Ok(val) = HeaderValue::from_str(&node_addr) {
                resp_parts
                    .headers
                    .insert(HeaderName::from_static("x-upstream-node"), val);
            }

            let boxed = resp_body.map_err(|e| Box::new(e) as BoxError).boxed();
            Ok(Response::from_parts(resp_parts, boxed))
        }
        Ok(Err(err)) => {
            let elapsed_us = started.elapsed().as_micros() as u64;
            guard.finish(elapsed_us, true);
            Err(AttemptFailure::Transport(err.to_string()))
        }
        Err(_) => {
            let elapsed_us = started.elapsed().as_micros() as u64;
            guard.finish(elapsed_us, true);
            Err(AttemptFailure::Timeout)
        }
    }
}

pub fn build_forward_path_and_query<'a>(
    orig_path: &'a str,
    orig_query: Option<&str>,
    route_prefix: &str,
    strip_prefix: bool,
) -> Cow<'a, str> {
    let path = if strip_prefix {
        let norm = route_prefix.trim_end_matches('/');
        if norm.is_empty() {
            orig_path
        } else if let Some(rest) = orig_path.strip_prefix(norm) {
            if rest.is_empty() { "/" } else { rest }
        } else {
            orig_path
        }
    } else {
        orig_path
    };

    match orig_query {
        Some(q) if !q.is_empty() => Cow::Owned(format!("{path}?{q}")),
        _ => Cow::Borrowed(path),
    }
}

#[inline]
fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
    )
}

#[inline]
fn strip_hop_by_hop(headers: &mut http::HeaderMap) {
    headers.remove(http::header::CONNECTION);
    headers.remove("keep-alive");
    headers.remove(http::header::PROXY_AUTHENTICATE);
    headers.remove(http::header::PROXY_AUTHORIZATION);
    headers.remove(http::header::TE);
    headers.remove(http::header::TRAILER);
    headers.remove(http::header::TRANSFER_ENCODING);
    headers.remove(http::header::UPGRADE);
}

#[cfg(test)]
mod tests {
    use super::build_forward_path_and_query;

    #[test]
    fn strip_prefix_builds_expected_upstream_path() {
        assert_eq!(
            build_forward_path_and_query("/api/v1/demo/items", Some("a=1"), "/api/v1/demo", true)
                .as_ref(),
            "/items?a=1"
        );
        assert_eq!(
            build_forward_path_and_query("/api/v1/demo", None, "/api/v1/demo", true).as_ref(),
            "/"
        );
        assert_eq!(
            build_forward_path_and_query("/api/v1/demo/items", None, "/api/v1/demo", false)
                .as_ref(),
            "/api/v1/demo/items"
        );
    }
}
