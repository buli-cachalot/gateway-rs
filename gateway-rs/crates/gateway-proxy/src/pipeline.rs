use bytes::Bytes;
use gateway_core::{
    ApiKeyRecord, GatewayRuntime, RateLimitBackend, RateLimitDecision, RateLimitKeyBy,
    RateLimitPolicy, Route, Upstream, hash_api_key,
};
use http::{HeaderName, HeaderValue, Request, Response, StatusCode};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Empty, Full};
use serde_json::json;
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Instant;
use tower::{Layer, Service};
use uuid::Uuid;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
pub type GatewayBody = BoxBody<Bytes, BoxError>;
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

#[derive(Debug, Clone, Copy)]
pub struct PeerAddr(pub SocketAddr);

#[derive(Debug, Clone, Copy)]
pub struct ActiveReplicas(pub u32);

#[derive(Debug, Clone)]
pub struct MatchedRouteLabel(pub Arc<OnceLock<String>>);

#[derive(Debug, Clone)]
pub struct MatchedRequestContext {
    pub route: Route,
    pub upstream: Upstream,
    pub api_key: Option<ApiKeyRecord>,
    pub rate_limit_policy: Option<RateLimitPolicy>,
}

pub fn full_body(bytes: impl Into<Bytes>) -> GatewayBody {
    Full::new(bytes.into())
        .map_err(|never| match never {})
        .boxed()
}

pub fn empty_body() -> GatewayBody {
    Empty::<Bytes>::new()
        .map_err(|never| match never {})
        .boxed()
}

pub fn json_error_response(status: StatusCode, code: &str, message: &str) -> Response<GatewayBody> {
    let payload = json!({
        "error": code,
        "message": message,
        "status": status.as_u16(),
    })
    .to_string();

    let mut resp = Response::new(full_body(payload));
    *resp.status_mut() = status;
    resp.headers_mut().insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    resp
}

pub fn extract_client_ip(req: &Request<hyper::body::Incoming>) -> String {
    if let Some(xff) = req.headers().get("x-forwarded-for")
        && let Ok(raw) = xff.to_str()
        && let Some(first) = raw.split(',').next()
    {
        let trimmed = first.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    if let Some(peer) = req.extensions().get::<PeerAddr>() {
        return peer.0.ip().to_string();
    }
    "unknown".to_string()
}

// ---------------------------------------------------------------------------
// 1. ObservabilityLayer (Request ID, instance header, metrics, tracing)
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct ObservabilityLayer {
    runtime: Arc<GatewayRuntime>,
}

impl ObservabilityLayer {
    pub fn new(runtime: Arc<GatewayRuntime>) -> Self {
        Self { runtime }
    }
}

impl<S> Layer<S> for ObservabilityLayer {
    type Service = ObservabilityService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ObservabilityService {
            inner,
            runtime: self.runtime.clone(),
        }
    }
}

#[derive(Clone)]
pub struct ObservabilityService<S> {
    inner: S,
    runtime: Arc<GatewayRuntime>,
}

impl<S> Service<Request<hyper::body::Incoming>> for ObservabilityService<S>
where
    S: Service<Request<hyper::body::Incoming>, Response = Response<GatewayBody>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = Response<GatewayBody>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: Request<hyper::body::Incoming>) -> Self::Future {
        let started = Instant::now();
        let method = req.method().clone();
        let path = req.uri().path().to_string();

        let req_id = req
            .headers()
            .get("x-request-id")
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.trim().is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| Uuid::new_v4().to_string());

        if let Ok(val) = HeaderValue::from_str(&req_id) {
            req.headers_mut()
                .insert(HeaderName::from_static("x-request-id"), val);
        }

        let route_label = Arc::new(OnceLock::new());
        req.extensions_mut()
            .insert(MatchedRouteLabel(route_label.clone()));

        let runtime = self.runtime.clone();
        let fut = self.inner.call(req);

        Box::pin(async move {
            let mut resp = fut.await?;
            let duration_us = started.elapsed().as_micros() as u64;
            let status = resp.status().as_u16();

            if let Ok(val) = HeaderValue::from_str(&req_id) {
                resp.headers_mut()
                    .insert(HeaderName::from_static("x-request-id"), val);
            }
            if let Ok(val) = HeaderValue::from_str(&runtime.instance_id) {
                resp.headers_mut()
                    .insert(HeaderName::from_static("x-gateway-instance"), val);
            }

            let route_name = route_label.get().map(String::as_str);
            runtime
                .metrics
                .record_request(route_name, status, duration_us);

            tracing::info!(
                request_id = %req_id,
                method = %method,
                path = %path,
                route = route_name.unwrap_or("unmatched"),
                status = status,
                latency_us = duration_us,
                "gateway request completed"
            );

            Ok(resp)
        })
    }
}

// ---------------------------------------------------------------------------
// 2. RoutingAuthLayer (Route matching + API Key validation)
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct RoutingAuthLayer {
    runtime: Arc<GatewayRuntime>,
}

impl RoutingAuthLayer {
    pub fn new(runtime: Arc<GatewayRuntime>) -> Self {
        Self { runtime }
    }
}

impl<S> Layer<S> for RoutingAuthLayer {
    type Service = RoutingAuthService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RoutingAuthService {
            inner,
            runtime: self.runtime.clone(),
        }
    }
}

#[derive(Clone)]
pub struct RoutingAuthService<S> {
    inner: S,
    runtime: Arc<GatewayRuntime>,
}

impl<S> Service<Request<hyper::body::Incoming>> for RoutingAuthService<S>
where
    S: Service<Request<hyper::body::Incoming>, Response = Response<GatewayBody>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = Response<GatewayBody>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: Request<hyper::body::Incoming>) -> Self::Future {
        let snapshot = self.runtime.snapshot.load_full();
        let path = req.uri().path().to_string();

        let Some(route) = snapshot.match_route(&path).cloned() else {
            return Box::pin(async {
                Ok(json_error_response(
                    StatusCode::NOT_FOUND,
                    "route_not_found",
                    "No active route matches the request path",
                ))
            });
        };

        if let Some(label) = req.extensions().get::<MatchedRouteLabel>() {
            let _ = label.0.set(route.name.clone());
        }

        let Some(upstream_bundle) = snapshot.upstreams.get(&route.upstream_id) else {
            return Box::pin(async {
                Ok(json_error_response(
                    StatusCode::BAD_GATEWAY,
                    "upstream_not_configured",
                    "Target upstream pool is missing from configuration",
                ))
            });
        };
        let upstream = upstream_bundle.upstream.clone();

        let provided_key = req
            .headers()
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let api_key = provided_key.and_then(|raw| {
            let hashed = hash_api_key(raw);
            snapshot.api_keys_by_hash.get(&hashed).cloned()
        });

        if route.require_api_key && api_key.is_none() {
            return Box::pin(async {
                Ok(json_error_response(
                    StatusCode::UNAUTHORIZED,
                    "invalid_api_key",
                    "Valid X-API-Key header is required for this route",
                ))
            });
        }

        let rate_limit_policy = api_key
            .as_ref()
            .and_then(|k| k.rate_limit_policy_id)
            .or(route.rate_limit_policy_id)
            .and_then(|pid| snapshot.rate_limit_policies.get(&pid).cloned());

        req.extensions_mut().insert(MatchedRequestContext {
            route,
            upstream,
            api_key,
            rate_limit_policy,
        });
        req.extensions_mut()
            .insert(ActiveReplicas(snapshot.active_replicas));

        let fut = self.inner.call(req);
        Box::pin(fut)
    }
}

// ---------------------------------------------------------------------------
// 3. RateLimitLayer (GCRA via governor with cluster-aware quota scaling)
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct RateLimitLayer {
    runtime: Arc<GatewayRuntime>,
}

impl RateLimitLayer {
    pub fn new(runtime: Arc<GatewayRuntime>) -> Self {
        Self { runtime }
    }
}

impl<S> Layer<S> for RateLimitLayer {
    type Service = RateLimitService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RateLimitService {
            inner,
            runtime: self.runtime.clone(),
        }
    }
}

#[derive(Clone)]
pub struct RateLimitService<S> {
    inner: S,
    runtime: Arc<GatewayRuntime>,
}

impl<S> Service<Request<hyper::body::Incoming>> for RateLimitService<S>
where
    S: Service<Request<hyper::body::Incoming>, Response = Response<GatewayBody>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = Response<GatewayBody>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<hyper::body::Incoming>) -> Self::Future {
        let ctx = req.extensions().get::<MatchedRequestContext>().cloned();
        let active_replicas = req
            .extensions()
            .get::<ActiveReplicas>()
            .map_or(1, |r| r.0.max(1));

        let Some(ctx) = ctx else {
            return Box::pin(async {
                Ok(json_error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "missing_context",
                    "Routing context missing before rate limiter",
                ))
            });
        };

        let Some(policy) = ctx.rate_limit_policy else {
            let fut = self.inner.call(req);
            return Box::pin(fut);
        };

        let key = match policy.key_by {
            RateLimitKeyBy::Ip => extract_client_ip(&req),
            RateLimitKeyBy::ApiKey => ctx
                .api_key
                .as_ref()
                .map(|k| k.key_hash.clone())
                .unwrap_or_else(|| extract_client_ip(&req)),
            RateLimitKeyBy::Global => "global".to_string(),
        };

        let decision = self
            .runtime
            .rate_limiter
            .check(&policy, &key, active_replicas);

        match decision {
            RateLimitDecision::Denied {
                configured_rps,
                effective_rps,
                scope,
                retry_after_secs,
            } => {
                self.runtime.metrics.record_rate_limited();
                Box::pin(async move {
                    let mut resp = json_error_response(
                        StatusCode::TOO_MANY_REQUESTS,
                        "rate_limit_exceeded",
                        "Request rate limit exceeded; retry later",
                    );
                    attach_rate_limit_headers(
                        &mut resp,
                        configured_rps,
                        effective_rps,
                        &scope.to_string(),
                    );
                    if let Ok(val) = HeaderValue::from_str(&retry_after_secs.to_string()) {
                        resp.headers_mut().insert(http::header::RETRY_AFTER, val);
                    }
                    Ok(resp)
                })
            }
            RateLimitDecision::Allowed {
                configured_rps,
                effective_rps,
                scope,
            } => {
                let fut = self.inner.call(req);
                Box::pin(async move {
                    let mut resp = fut.await?;
                    attach_rate_limit_headers(
                        &mut resp,
                        configured_rps,
                        effective_rps,
                        &scope.to_string(),
                    );
                    Ok(resp)
                })
            }
        }
    }
}

fn attach_rate_limit_headers(
    resp: &mut Response<GatewayBody>,
    configured_rps: u32,
    effective_rps: u32,
    scope: &str,
) {
    if let Ok(val) = HeaderValue::from_str(&configured_rps.to_string()) {
        resp.headers_mut()
            .insert(HeaderName::from_static("x-ratelimit-limit"), val);
    }
    if let Ok(val) = HeaderValue::from_str(&effective_rps.to_string()) {
        resp.headers_mut()
            .insert(HeaderName::from_static("x-ratelimit-effective-limit"), val);
    }
    if let Ok(val) = HeaderValue::from_str(scope) {
        resp.headers_mut()
            .insert(HeaderName::from_static("x-ratelimit-scope"), val);
    }
}
