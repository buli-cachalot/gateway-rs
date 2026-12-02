use crate::db::{
    CreateApiKeyInput, CreateNodeInput, CreateRateLimitInput, CreateRouteInput,
    CreateUpstreamInput, PgConfigRepository, UpdateNodeInput, UpdateRateLimitInput,
    UpdateRouteInput, UpdateUpstreamInput,
};
use crate::sync::ConfigSyncManager;
use axum::extract::{Path, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use gateway_core::GatewayRuntime;
use serde_json::json;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::watch;
use uuid::Uuid;

#[derive(Clone)]
pub struct ControlState {
    pub runtime: Arc<GatewayRuntime>,
    pub repo: Arc<PgConfigRepository>,
    pub sync: Arc<ConfigSyncManager>,
}

pub enum ApiError {
    BadRequest(String),
    NotFound(String),
    Conflict(String),
    Internal(String),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code, message) = match self {
            Self::BadRequest(msg) => (StatusCode::BAD_REQUEST, "bad_request", msg),
            Self::NotFound(msg) => (StatusCode::NOT_FOUND, "not_found", msg),
            Self::Conflict(msg) => (StatusCode::CONFLICT, "conflict", msg),
            Self::Internal(msg) => (StatusCode::INTERNAL_SERVER_ERROR, "internal_error", msg),
        };
        (
            status,
            Json(json!({
                "error": code,
                "message": message,
                "status": status.as_u16(),
            })),
        )
            .into_response()
    }
}

impl From<sqlx::Error> for ApiError {
    fn from(err: sqlx::Error) -> Self {
        match &err {
            sqlx::Error::RowNotFound => Self::NotFound("Requested resource not found".to_string()),
            sqlx::Error::Database(db_err) => {
                let code = db_err.code().unwrap_or_default();
                match code.as_ref() {
                    "23505" => Self::Conflict(db_err.message().to_string()),
                    "23503" | "23514" | "22P02" => Self::BadRequest(db_err.message().to_string()),
                    _ => Self::Internal(db_err.message().to_string()),
                }
            }
            _ => Self::Internal(err.to_string()),
        }
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(err: anyhow::Error) -> Self {
        if let Some(sqlx_err) = err.downcast_ref::<sqlx::Error>() {
            match sqlx_err {
                sqlx::Error::RowNotFound => {
                    return Self::NotFound("Requested resource not found".to_string());
                }
                sqlx::Error::Database(db_err) => {
                    let code = db_err.code().unwrap_or_default();
                    return match code.as_ref() {
                        "23505" => Self::Conflict(db_err.message().to_string()),
                        "23503" | "23514" | "22P02" => {
                            Self::BadRequest(db_err.message().to_string())
                        }
                        _ => Self::Internal(db_err.message().to_string()),
                    };
                }
                _ => {}
            }
        }
        Self::Internal(err.to_string())
    }
}

pub fn build_control_router(state: ControlState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/metrics", get(metrics_prometheus))
        .route("/metrics/json", get(metrics_json))
        .route("/admin/snapshot", get(get_snapshot))
        .route(
            "/admin/upstreams",
            get(list_upstreams).post(create_upstream),
        )
        .route(
            "/admin/upstreams/{id}",
            put(update_upstream).delete(delete_upstream),
        )
        .route("/admin/upstreams/{id}/nodes", post(create_node))
        .route("/admin/nodes/{id}", put(update_node).delete(delete_node))
        .route(
            "/admin/rate-limits",
            get(list_rate_limits).post(create_rate_limit),
        )
        .route(
            "/admin/rate-limits/{id}",
            put(update_rate_limit).delete(delete_rate_limit),
        )
        .route("/admin/routes", get(list_routes).post(create_route))
        .route("/admin/routes/{id}", put(update_route).delete(delete_route))
        .route("/admin/api-keys", get(list_api_keys).post(create_api_key))
        .route("/admin/api-keys/{id}", delete(delete_api_key))
        .with_state(state)
}

pub async fn serve_control_plane(
    addr: SocketAddr,
    state: ControlState,
    shutdown_rx: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    tracing::info!(%addr, "control plane listening");
    serve_control_plane_listener(listener, state, shutdown_rx).await
}

pub async fn serve_control_plane_listener(
    listener: TcpListener,
    state: ControlState,
    mut shutdown_rx: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let app = build_control_router(state);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            while !*shutdown_rx.borrow() {
                if shutdown_rx.changed().await.is_err() {
                    break;
                }
            }
            tracing::info!("control plane shutting down");
        })
        .await?;
    Ok(())
}

async fn health(State(state): State<ControlState>) -> impl IntoResponse {
    Json(json!({
        "status": "ok",
        "instance_id": state.runtime.instance_id,
    }))
}

async fn ready(State(state): State<ControlState>) -> Response {
    if !state.runtime.is_ready() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "status": "starting" })),
        )
            .into_response();
    }
    match state.repo.ping().await {
        Ok(()) => (StatusCode::OK, Json(json!({ "status": "ready" }))).into_response(),
        Err(err) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "status": "db_unavailable", "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn metrics_prometheus(State(state): State<ControlState>) -> Response {
    let active_replicas = state.runtime.snapshot.load().active_replicas;
    let body = state
        .runtime
        .metrics
        .render_prometheus(&state.runtime.lb_registry, active_replicas);
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )],
        body,
    )
        .into_response()
}

async fn metrics_json(State(state): State<ControlState>) -> impl IntoResponse {
    let active_replicas = state.runtime.snapshot.load().active_replicas;
    Json(
        state
            .runtime
            .metrics
            .render_json(&state.runtime.lb_registry, active_replicas),
    )
}

async fn get_snapshot(State(state): State<ControlState>) -> impl IntoResponse {
    let snap = state.runtime.snapshot.load_full();
    let routes: Vec<_> = snap.routes.iter().map(|r| r.as_ref()).collect();
    let upstreams: Vec<_> = snap.upstreams.values().map(|u| u.as_ref()).collect();
    let policies: Vec<_> = snap
        .rate_limit_policies
        .values()
        .map(|p| p.as_ref())
        .collect();
    Json(json!({
        "instance_id": state.runtime.instance_id,
        "version": snap.version,
        "active_replicas": snap.active_replicas,
        "routes": routes,
        "upstreams": upstreams,
        "rate_limit_policies": policies,
        "api_keys_count": snap.api_keys_by_hash.len(),
        "runtime_stats": state.runtime.lb_registry.all_stats(),
    }))
}

async fn list_upstreams(State(state): State<ControlState>) -> Result<impl IntoResponse, ApiError> {
    let items = state.repo.list_upstreams().await?;
    Ok(Json(items))
}

async fn create_upstream(
    State(state): State<ControlState>,
    Json(input): Json<CreateUpstreamInput>,
) -> Result<impl IntoResponse, ApiError> {
    let created = state.repo.create_upstream(input).await?;
    let _ = state.sync.reload_now().await;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn update_upstream(
    State(state): State<ControlState>,
    Path(id): Path<Uuid>,
    Json(input): Json<UpdateUpstreamInput>,
) -> Result<impl IntoResponse, ApiError> {
    let updated = state
        .repo
        .update_upstream(id, input)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("upstream {id} not found")))?;
    let _ = state.sync.reload_now().await;
    Ok(Json(updated))
}

async fn delete_upstream(
    State(state): State<ControlState>,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, ApiError> {
    if !state.repo.delete_upstream(id).await? {
        return Err(ApiError::NotFound(format!("upstream {id} not found")));
    }
    let _ = state.sync.reload_now().await;
    Ok(StatusCode::NO_CONTENT)
}

async fn create_node(
    State(state): State<ControlState>,
    Path(upstream_id): Path<Uuid>,
    Json(input): Json<CreateNodeInput>,
) -> Result<impl IntoResponse, ApiError> {
    let created = state.repo.create_upstream_node(upstream_id, input).await?;
    let _ = state.sync.reload_now().await;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn update_node(
    State(state): State<ControlState>,
    Path(id): Path<Uuid>,
    Json(input): Json<UpdateNodeInput>,
) -> Result<impl IntoResponse, ApiError> {
    let updated = state
        .repo
        .update_upstream_node(id, input)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("upstream node {id} not found")))?;
    let _ = state.sync.reload_now().await;
    Ok(Json(updated))
}

async fn delete_node(
    State(state): State<ControlState>,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, ApiError> {
    if !state.repo.delete_upstream_node(id).await? {
        return Err(ApiError::NotFound(format!("upstream node {id} not found")));
    }
    let _ = state.sync.reload_now().await;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_rate_limits(State(state): State<ControlState>) -> Result<impl IntoResponse, ApiError> {
    let items = state.repo.list_rate_limits().await?;
    Ok(Json(items))
}

async fn create_rate_limit(
    State(state): State<ControlState>,
    Json(input): Json<CreateRateLimitInput>,
) -> Result<impl IntoResponse, ApiError> {
    let created = state.repo.create_rate_limit(input).await?;
    let _ = state.sync.reload_now().await;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn update_rate_limit(
    State(state): State<ControlState>,
    Path(id): Path<Uuid>,
    Json(input): Json<UpdateRateLimitInput>,
) -> Result<impl IntoResponse, ApiError> {
    let updated = state
        .repo
        .update_rate_limit(id, input)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("rate limit policy {id} not found")))?;
    let _ = state.sync.reload_now().await;
    Ok(Json(updated))
}

async fn delete_rate_limit(
    State(state): State<ControlState>,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, ApiError> {
    if !state.repo.delete_rate_limit(id).await? {
        return Err(ApiError::NotFound(format!(
            "rate limit policy {id} not found"
        )));
    }
    let _ = state.sync.reload_now().await;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_routes(State(state): State<ControlState>) -> Result<impl IntoResponse, ApiError> {
    let items = state.repo.list_routes().await?;
    Ok(Json(items))
}

async fn create_route(
    State(state): State<ControlState>,
    Json(input): Json<CreateRouteInput>,
) -> Result<impl IntoResponse, ApiError> {
    let created = state.repo.create_route(input).await?;
    let _ = state.sync.reload_now().await;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn update_route(
    State(state): State<ControlState>,
    Path(id): Path<Uuid>,
    Json(input): Json<UpdateRouteInput>,
) -> Result<impl IntoResponse, ApiError> {
    let updated = state
        .repo
        .update_route(id, input)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("route {id} not found")))?;
    let _ = state.sync.reload_now().await;
    Ok(Json(updated))
}

async fn delete_route(
    State(state): State<ControlState>,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, ApiError> {
    if !state.repo.delete_route(id).await? {
        return Err(ApiError::NotFound(format!("route {id} not found")));
    }
    let _ = state.sync.reload_now().await;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_api_keys(State(state): State<ControlState>) -> Result<impl IntoResponse, ApiError> {
    let items = state.repo.list_api_keys().await?;
    Ok(Json(items))
}

async fn create_api_key(
    State(state): State<ControlState>,
    Json(input): Json<CreateApiKeyInput>,
) -> Result<impl IntoResponse, ApiError> {
    let created = state.repo.create_api_key(input).await?;
    let _ = state.sync.reload_now().await;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn delete_api_key(
    State(state): State<ControlState>,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, ApiError> {
    if !state.repo.delete_api_key(id).await? {
        return Err(ApiError::NotFound(format!("api key {id} not found")));
    }
    let _ = state.sync.reload_now().await;
    Ok(StatusCode::NO_CONTENT)
}
