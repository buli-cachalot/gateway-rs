use chrono::{DateTime, Utc};
use gateway_core::{
    ApiKeyRecord, GatewayConfigSnapshot, LbStrategy, RateLimitKeyBy, RateLimitPolicy,
    RateLimitScope, Route, Upstream, UpstreamBundle, UpstreamNode, api_key_prefix, hash_api_key,
};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use sqlx::{FromRow, PgPool};
use std::collections::HashMap;
use std::str::FromStr;
use uuid::Uuid;

#[derive(Clone)]
pub struct PgConfigRepository {
    pool: PgPool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateUpstreamInput {
    pub name: String,
    #[serde(default)]
    pub lb_strategy: LbStrategy,
    #[serde(default = "default_health_path")]
    pub health_check_path: String,
    #[serde(default = "default_health_interval")]
    pub health_check_interval_ms: i32,
    #[serde(default = "default_health_timeout")]
    pub health_check_timeout_ms: i32,
    #[serde(default = "default_threshold")]
    pub unhealthy_threshold: i32,
    #[serde(default = "default_threshold")]
    pub healthy_threshold: i32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpdateUpstreamInput {
    pub name: Option<String>,
    pub lb_strategy: Option<LbStrategy>,
    pub health_check_path: Option<String>,
    pub health_check_interval_ms: Option<i32>,
    pub health_check_timeout_ms: Option<i32>,
    pub unhealthy_threshold: Option<i32>,
    pub healthy_threshold: Option<i32>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateNodeInput {
    pub address: String,
    #[serde(default = "default_weight")]
    pub weight: i32,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpdateNodeInput {
    pub address: Option<String>,
    pub weight: Option<i32>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateRateLimitInput {
    pub name: String,
    pub requests_per_second: i32,
    pub burst_size: i32,
    #[serde(default)]
    pub key_by: RateLimitKeyBy,
    #[serde(default)]
    pub scope: RateLimitScope,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpdateRateLimitInput {
    pub name: Option<String>,
    pub requests_per_second: Option<i32>,
    pub burst_size: Option<i32>,
    pub key_by: Option<RateLimitKeyBy>,
    pub scope: Option<RateLimitScope>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateRouteInput {
    pub name: String,
    pub path_prefix: String,
    #[serde(default)]
    pub strip_prefix: bool,
    pub upstream_id: Uuid,
    pub rate_limit_policy_id: Option<Uuid>,
    #[serde(default)]
    pub require_api_key: bool,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: i32,
    #[serde(default)]
    pub priority: i32,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpdateRouteInput {
    pub name: Option<String>,
    pub path_prefix: Option<String>,
    pub strip_prefix: Option<bool>,
    pub upstream_id: Option<Uuid>,
    pub rate_limit_policy_id: Option<Option<Uuid>>,
    pub require_api_key: Option<bool>,
    pub timeout_ms: Option<i32>,
    pub priority: Option<i32>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateApiKeyInput {
    pub client_name: String,
    pub raw_key: Option<String>,
    pub rate_limit_policy_id: Option<Uuid>,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct CreatedApiKeyResponse {
    pub record: ApiKeyRecord,
    pub raw_key: String,
}

fn default_health_path() -> String {
    "/health".to_string()
}
fn default_health_interval() -> i32 {
    5000
}
fn default_health_timeout() -> i32 {
    2000
}
fn default_threshold() -> i32 {
    2
}
fn default_weight() -> i32 {
    1
}
fn default_timeout_ms() -> i32 {
    10000
}
fn default_true() -> bool {
    true
}

#[derive(FromRow)]
struct UpstreamRow {
    id: Uuid,
    name: String,
    lb_strategy: String,
    health_check_path: String,
    health_check_interval_ms: i32,
    health_check_timeout_ms: i32,
    unhealthy_threshold: i32,
    healthy_threshold: i32,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl TryFrom<UpstreamRow> for Upstream {
    type Error = anyhow::Error;

    fn try_from(row: UpstreamRow) -> Result<Self, Self::Error> {
        Ok(Self {
            id: row.id,
            name: row.name,
            lb_strategy: LbStrategy::from_str(&row.lb_strategy).map_err(anyhow::Error::msg)?,
            health_check_path: row.health_check_path,
            health_check_interval_ms: row.health_check_interval_ms.max(200) as u64,
            health_check_timeout_ms: row.health_check_timeout_ms.max(100) as u64,
            unhealthy_threshold: row.unhealthy_threshold.max(1) as u32,
            healthy_threshold: row.healthy_threshold.max(1) as u32,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
    }
}

#[derive(FromRow)]
struct UpstreamNodeRow {
    id: Uuid,
    upstream_id: Uuid,
    address: String,
    weight: i32,
    enabled: bool,
    created_at: DateTime<Utc>,
}

impl From<UpstreamNodeRow> for UpstreamNode {
    fn from(row: UpstreamNodeRow) -> Self {
        Self {
            id: row.id,
            upstream_id: row.upstream_id,
            address: row.address,
            weight: row.weight.max(1) as u32,
            enabled: row.enabled,
            created_at: row.created_at,
        }
    }
}

#[derive(FromRow)]
struct RateLimitPolicyRow {
    id: Uuid,
    name: String,
    requests_per_second: i32,
    burst_size: i32,
    key_by: String,
    scope: String,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl TryFrom<RateLimitPolicyRow> for RateLimitPolicy {
    type Error = anyhow::Error;

    fn try_from(row: RateLimitPolicyRow) -> Result<Self, Self::Error> {
        Ok(Self {
            id: row.id,
            name: row.name,
            requests_per_second: row.requests_per_second.max(1) as u32,
            burst_size: row.burst_size.max(1) as u32,
            key_by: RateLimitKeyBy::from_str(&row.key_by).map_err(anyhow::Error::msg)?,
            scope: RateLimitScope::from_str(&row.scope).map_err(anyhow::Error::msg)?,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
    }
}

#[derive(FromRow)]
struct RouteRow {
    id: Uuid,
    name: String,
    path_prefix: String,
    strip_prefix: bool,
    upstream_id: Uuid,
    rate_limit_policy_id: Option<Uuid>,
    require_api_key: bool,
    timeout_ms: i32,
    priority: i32,
    enabled: bool,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl From<RouteRow> for Route {
    fn from(row: RouteRow) -> Self {
        Self {
            id: row.id,
            name: row.name,
            path_prefix: row.path_prefix,
            strip_prefix: row.strip_prefix,
            upstream_id: row.upstream_id,
            rate_limit_policy_id: row.rate_limit_policy_id,
            require_api_key: row.require_api_key,
            timeout_ms: row.timeout_ms.max(100) as u64,
            priority: row.priority,
            enabled: row.enabled,
            created_at: row.created_at,
            updated_at: row.updated_at,
        }
    }
}

#[derive(FromRow)]
struct ApiKeyRow {
    id: Uuid,
    key_prefix: String,
    key_hash: String,
    client_name: String,
    rate_limit_policy_id: Option<Uuid>,
    enabled: bool,
    created_at: DateTime<Utc>,
}

impl From<ApiKeyRow> for ApiKeyRecord {
    fn from(row: ApiKeyRow) -> Self {
        Self {
            id: row.id,
            key_prefix: row.key_prefix,
            key_hash: row.key_hash,
            client_name: row.client_name,
            rate_limit_policy_id: row.rate_limit_policy_id,
            enabled: row.enabled,
            created_at: row.created_at,
        }
    }
}

impl PgConfigRepository {
    pub async fn connect(database_url: &str) -> Result<Self, sqlx::Error> {
        let pool = PgPoolOptions::new()
            .max_connections(16)
            .connect(database_url)
            .await?;
        Ok(Self { pool })
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn run_migrations(&self) -> Result<(), sqlx::migrate::MigrateError> {
        sqlx::migrate!("../../migrations").run(&self.pool).await
    }

    pub async fn ping(&self) -> Result<(), sqlx::Error> {
        sqlx::query("SELECT 1").execute(&self.pool).await?;
        Ok(())
    }

    pub async fn notify_config_changed(&self, reason: &str) -> Result<(), sqlx::Error> {
        sqlx::query("SELECT pg_notify('gateway_config_changed', $1)")
            .bind(reason)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn upsert_heartbeat(&self, instance_id: &str) -> Result<u32, sqlx::Error> {
        sqlx::query(
            "INSERT INTO gateway_instances (instance_id, started_at, last_heartbeat)
             VALUES ($1, NOW(), NOW())
             ON CONFLICT (instance_id) DO UPDATE SET last_heartbeat = NOW()",
        )
        .bind(instance_id)
        .execute(&self.pool)
        .await?;

        sqlx::query(
            "DELETE FROM gateway_instances WHERE last_heartbeat < NOW() - INTERVAL '15 seconds'",
        )
        .execute(&self.pool)
        .await?;

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*)::BIGINT FROM gateway_instances")
            .fetch_one(&self.pool)
            .await?;
        Ok(count.max(1) as u32)
    }

    pub async fn load_snapshot(
        &self,
        version: u64,
        active_replicas: u32,
    ) -> anyhow::Result<GatewayConfigSnapshot> {
        let upstreams = self.list_upstreams_only().await?;
        let nodes = self.list_all_nodes().await?;
        let policies = self.list_rate_limits().await?;
        let routes = self.list_routes().await?;
        let api_keys = self.list_api_keys().await?;

        Ok(GatewayConfigSnapshot::build(
            version,
            active_replicas,
            routes,
            upstreams,
            nodes,
            policies,
            api_keys,
        ))
    }

    async fn list_upstreams_only(&self) -> anyhow::Result<Vec<Upstream>> {
        let rows: Vec<UpstreamRow> = sqlx::query_as(
            "SELECT id, name, lb_strategy, health_check_path, health_check_interval_ms,
                    health_check_timeout_ms, unhealthy_threshold, healthy_threshold,
                    created_at, updated_at
             FROM upstreams ORDER BY name",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(Upstream::try_from).collect()
    }

    async fn list_all_nodes(&self) -> Result<Vec<UpstreamNode>, sqlx::Error> {
        let rows: Vec<UpstreamNodeRow> = sqlx::query_as(
            "SELECT id, upstream_id, address, weight, enabled, created_at
             FROM upstream_nodes ORDER BY address",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(UpstreamNode::from).collect())
    }

    pub async fn list_upstreams(&self) -> anyhow::Result<Vec<UpstreamBundle>> {
        let upstreams = self.list_upstreams_only().await?;
        let nodes = self.list_all_nodes().await?;
        let mut by_upstream: HashMap<Uuid, Vec<UpstreamNode>> = HashMap::new();
        for node in nodes {
            by_upstream.entry(node.upstream_id).or_default().push(node);
        }
        Ok(upstreams
            .into_iter()
            .map(|upstream| {
                let id = upstream.id;
                UpstreamBundle {
                    upstream,
                    nodes: by_upstream.remove(&id).unwrap_or_default(),
                }
            })
            .collect())
    }

    pub async fn create_upstream(&self, input: CreateUpstreamInput) -> anyhow::Result<Upstream> {
        let row: UpstreamRow = sqlx::query_as(
            "INSERT INTO upstreams (name, lb_strategy, health_check_path, health_check_interval_ms,
                                    health_check_timeout_ms, unhealthy_threshold, healthy_threshold)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             RETURNING id, name, lb_strategy, health_check_path, health_check_interval_ms,
                       health_check_timeout_ms, unhealthy_threshold, healthy_threshold,
                       created_at, updated_at",
        )
        .bind(&input.name)
        .bind(input.lb_strategy.to_string())
        .bind(&input.health_check_path)
        .bind(input.health_check_interval_ms)
        .bind(input.health_check_timeout_ms)
        .bind(input.unhealthy_threshold)
        .bind(input.healthy_threshold)
        .fetch_one(&self.pool)
        .await?;

        self.notify_config_changed("upstream_created").await?;
        Upstream::try_from(row)
    }

    pub async fn update_upstream(
        &self,
        id: Uuid,
        input: UpdateUpstreamInput,
    ) -> anyhow::Result<Option<Upstream>> {
        let row: Option<UpstreamRow> = sqlx::query_as(
            "UPDATE upstreams
             SET name = COALESCE($2, name),
                 lb_strategy = COALESCE($3, lb_strategy),
                 health_check_path = COALESCE($4, health_check_path),
                 health_check_interval_ms = COALESCE($5, health_check_interval_ms),
                 health_check_timeout_ms = COALESCE($6, health_check_timeout_ms),
                 unhealthy_threshold = COALESCE($7, unhealthy_threshold),
                 healthy_threshold = COALESCE($8, healthy_threshold),
                 updated_at = NOW()
             WHERE id = $1
             RETURNING id, name, lb_strategy, health_check_path, health_check_interval_ms,
                       health_check_timeout_ms, unhealthy_threshold, healthy_threshold,
                       created_at, updated_at",
        )
        .bind(id)
        .bind(input.name)
        .bind(input.lb_strategy.map(|s| s.to_string()))
        .bind(input.health_check_path)
        .bind(input.health_check_interval_ms)
        .bind(input.health_check_timeout_ms)
        .bind(input.unhealthy_threshold)
        .bind(input.healthy_threshold)
        .fetch_optional(&self.pool)
        .await?;

        if let Some(r) = row {
            self.notify_config_changed("upstream_updated").await?;
            Ok(Some(Upstream::try_from(r)?))
        } else {
            Ok(None)
        }
    }

    pub async fn delete_upstream(&self, id: Uuid) -> Result<bool, sqlx::Error> {
        let res = sqlx::query("DELETE FROM upstreams WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() > 0 {
            self.notify_config_changed("upstream_deleted").await?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub async fn create_upstream_node(
        &self,
        upstream_id: Uuid,
        input: CreateNodeInput,
    ) -> Result<UpstreamNode, sqlx::Error> {
        let row: UpstreamNodeRow = sqlx::query_as(
            "INSERT INTO upstream_nodes (upstream_id, address, weight, enabled)
             VALUES ($1, $2, $3, $4)
             RETURNING id, upstream_id, address, weight, enabled, created_at",
        )
        .bind(upstream_id)
        .bind(&input.address)
        .bind(input.weight)
        .bind(input.enabled)
        .fetch_one(&self.pool)
        .await?;

        self.notify_config_changed("node_created").await?;
        Ok(UpstreamNode::from(row))
    }

    pub async fn update_upstream_node(
        &self,
        id: Uuid,
        input: UpdateNodeInput,
    ) -> Result<Option<UpstreamNode>, sqlx::Error> {
        let row: Option<UpstreamNodeRow> = sqlx::query_as(
            "UPDATE upstream_nodes
             SET address = COALESCE($2, address),
                 weight = COALESCE($3, weight),
                 enabled = COALESCE($4, enabled)
             WHERE id = $1
             RETURNING id, upstream_id, address, weight, enabled, created_at",
        )
        .bind(id)
        .bind(input.address)
        .bind(input.weight)
        .bind(input.enabled)
        .fetch_optional(&self.pool)
        .await?;

        if let Some(r) = row {
            self.notify_config_changed("node_updated").await?;
            Ok(Some(UpstreamNode::from(r)))
        } else {
            Ok(None)
        }
    }

    pub async fn delete_upstream_node(&self, id: Uuid) -> Result<bool, sqlx::Error> {
        let res = sqlx::query("DELETE FROM upstream_nodes WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() > 0 {
            self.notify_config_changed("node_deleted").await?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub async fn list_rate_limits(&self) -> anyhow::Result<Vec<RateLimitPolicy>> {
        let rows: Vec<RateLimitPolicyRow> = sqlx::query_as(
            "SELECT id, name, requests_per_second, burst_size, key_by, scope, created_at, updated_at
             FROM rate_limit_policies ORDER BY name",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(RateLimitPolicy::try_from).collect()
    }

    pub async fn create_rate_limit(
        &self,
        input: CreateRateLimitInput,
    ) -> anyhow::Result<RateLimitPolicy> {
        let row: RateLimitPolicyRow = sqlx::query_as(
            "INSERT INTO rate_limit_policies (name, requests_per_second, burst_size, key_by, scope)
             VALUES ($1, $2, $3, $4, $5)
             RETURNING id, name, requests_per_second, burst_size, key_by, scope, created_at, updated_at",
        )
        .bind(&input.name)
        .bind(input.requests_per_second)
        .bind(input.burst_size)
        .bind(input.key_by.to_string())
        .bind(input.scope.to_string())
        .fetch_one(&self.pool)
        .await?;

        self.notify_config_changed("rate_limit_created").await?;
        RateLimitPolicy::try_from(row)
    }

    pub async fn update_rate_limit(
        &self,
        id: Uuid,
        input: UpdateRateLimitInput,
    ) -> anyhow::Result<Option<RateLimitPolicy>> {
        let row: Option<RateLimitPolicyRow> = sqlx::query_as(
            "UPDATE rate_limit_policies
             SET name = COALESCE($2, name),
                 requests_per_second = COALESCE($3, requests_per_second),
                 burst_size = COALESCE($4, burst_size),
                 key_by = COALESCE($5, key_by),
                 scope = COALESCE($6, scope),
                 updated_at = NOW()
             WHERE id = $1
             RETURNING id, name, requests_per_second, burst_size, key_by, scope, created_at, updated_at",
        )
        .bind(id)
        .bind(input.name)
        .bind(input.requests_per_second)
        .bind(input.burst_size)
        .bind(input.key_by.map(|v| v.to_string()))
        .bind(input.scope.map(|v| v.to_string()))
        .fetch_optional(&self.pool)
        .await?;

        if let Some(r) = row {
            self.notify_config_changed("rate_limit_updated").await?;
            Ok(Some(RateLimitPolicy::try_from(r)?))
        } else {
            Ok(None)
        }
    }

    pub async fn delete_rate_limit(&self, id: Uuid) -> Result<bool, sqlx::Error> {
        let res = sqlx::query("DELETE FROM rate_limit_policies WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() > 0 {
            self.notify_config_changed("rate_limit_deleted").await?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub async fn list_routes(&self) -> Result<Vec<Route>, sqlx::Error> {
        let rows: Vec<RouteRow> = sqlx::query_as(
            "SELECT id, name, path_prefix, strip_prefix, upstream_id, rate_limit_policy_id,
                    require_api_key, timeout_ms, priority, enabled, created_at, updated_at
             FROM routes ORDER BY priority DESC, name",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(Route::from).collect())
    }

    pub async fn create_route(&self, input: CreateRouteInput) -> Result<Route, sqlx::Error> {
        let row: RouteRow = sqlx::query_as(
            "INSERT INTO routes (name, path_prefix, strip_prefix, upstream_id, rate_limit_policy_id,
                                 require_api_key, timeout_ms, priority, enabled)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             RETURNING id, name, path_prefix, strip_prefix, upstream_id, rate_limit_policy_id,
                       require_api_key, timeout_ms, priority, enabled, created_at, updated_at",
        )
        .bind(&input.name)
        .bind(&input.path_prefix)
        .bind(input.strip_prefix)
        .bind(input.upstream_id)
        .bind(input.rate_limit_policy_id)
        .bind(input.require_api_key)
        .bind(input.timeout_ms)
        .bind(input.priority)
        .bind(input.enabled)
        .fetch_one(&self.pool)
        .await?;

        self.notify_config_changed("route_created").await?;
        Ok(Route::from(row))
    }

    pub async fn update_route(
        &self,
        id: Uuid,
        input: UpdateRouteInput,
    ) -> Result<Option<Route>, sqlx::Error> {
        let update_policy = input.rate_limit_policy_id.is_some();
        let new_policy = input.rate_limit_policy_id.flatten();

        let row: Option<RouteRow> = sqlx::query_as(
            "UPDATE routes
             SET name = COALESCE($2, name),
                 path_prefix = COALESCE($3, path_prefix),
                 strip_prefix = COALESCE($4, strip_prefix),
                 upstream_id = COALESCE($5, upstream_id),
                 rate_limit_policy_id = CASE WHEN $6 THEN $7 ELSE rate_limit_policy_id END,
                 require_api_key = COALESCE($8, require_api_key),
                 timeout_ms = COALESCE($9, timeout_ms),
                 priority = COALESCE($10, priority),
                 enabled = COALESCE($11, enabled),
                 updated_at = NOW()
             WHERE id = $1
             RETURNING id, name, path_prefix, strip_prefix, upstream_id, rate_limit_policy_id,
                       require_api_key, timeout_ms, priority, enabled, created_at, updated_at",
        )
        .bind(id)
        .bind(input.name)
        .bind(input.path_prefix)
        .bind(input.strip_prefix)
        .bind(input.upstream_id)
        .bind(update_policy)
        .bind(new_policy)
        .bind(input.require_api_key)
        .bind(input.timeout_ms)
        .bind(input.priority)
        .bind(input.enabled)
        .fetch_optional(&self.pool)
        .await?;

        if let Some(r) = row {
            self.notify_config_changed("route_updated").await?;
            Ok(Some(Route::from(r)))
        } else {
            Ok(None)
        }
    }

    pub async fn delete_route(&self, id: Uuid) -> Result<bool, sqlx::Error> {
        let res = sqlx::query("DELETE FROM routes WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() > 0 {
            self.notify_config_changed("route_deleted").await?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub async fn list_api_keys(&self) -> Result<Vec<ApiKeyRecord>, sqlx::Error> {
        let rows: Vec<ApiKeyRow> = sqlx::query_as(
            "SELECT id, key_prefix, key_hash, client_name, rate_limit_policy_id, enabled, created_at
             FROM api_keys ORDER BY created_at DESC",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(ApiKeyRecord::from).collect())
    }

    pub async fn create_api_key(
        &self,
        input: CreateApiKeyInput,
    ) -> Result<CreatedApiKeyResponse, sqlx::Error> {
        let raw_key = input
            .raw_key
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("gw_{}", Uuid::new_v4().simple()));
        let prefix = api_key_prefix(&raw_key);
        let hash = hash_api_key(&raw_key);

        let row: ApiKeyRow = sqlx::query_as(
            "INSERT INTO api_keys (key_prefix, key_hash, client_name, rate_limit_policy_id, enabled)
             VALUES ($1, $2, $3, $4, $5)
             RETURNING id, key_prefix, key_hash, client_name, rate_limit_policy_id, enabled, created_at",
        )
        .bind(&prefix)
        .bind(&hash)
        .bind(&input.client_name)
        .bind(input.rate_limit_policy_id)
        .bind(input.enabled)
        .fetch_one(&self.pool)
        .await?;

        self.notify_config_changed("api_key_created").await?;
        Ok(CreatedApiKeyResponse {
            record: ApiKeyRecord::from(row),
            raw_key,
        })
    }

    pub async fn delete_api_key(&self, id: Uuid) -> Result<bool, sqlx::Error> {
        let res = sqlx::query("DELETE FROM api_keys WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() > 0 {
            self.notify_config_changed("api_key_deleted").await?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub async fn seed_demo_if_empty(&self, demo_nodes: &[String]) -> anyhow::Result<()> {
        sqlx::query("SELECT pg_advisory_lock(774201)")
            .execute(&self.pool)
            .await?;

        let result = self.seed_demo_inner(demo_nodes).await;

        let _ = sqlx::query("SELECT pg_advisory_unlock(774201)")
            .execute(&self.pool)
            .await;

        result
    }

    async fn seed_demo_inner(&self, demo_nodes: &[String]) -> anyhow::Result<()> {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*)::BIGINT FROM upstreams")
            .fetch_one(&self.pool)
            .await?;
        if count > 0 {
            return Ok(());
        }

        let upstream = self
            .create_upstream(CreateUpstreamInput {
                name: "mock-backend".to_string(),
                lb_strategy: LbStrategy::AdaptiveEwma,
                health_check_path: "/health".to_string(),
                health_check_interval_ms: 3000,
                health_check_timeout_ms: 1500,
                unhealthy_threshold: 2,
                healthy_threshold: 2,
            })
            .await?;

        for addr in demo_nodes {
            let trimmed = addr.trim();
            if !trimmed.is_empty() {
                self.create_upstream_node(
                    upstream.id,
                    CreateNodeInput {
                        address: trimmed.to_string(),
                        weight: 1,
                        enabled: true,
                    },
                )
                .await?;
            }
        }

        let public_policy = self
            .create_rate_limit(CreateRateLimitInput {
                name: "demo-public".to_string(),
                requests_per_second: 20,
                burst_size: 40,
                key_by: RateLimitKeyBy::Ip,
                scope: RateLimitScope::ClusterDivided,
            })
            .await?;

        let vip_policy = self
            .create_rate_limit(CreateRateLimitInput {
                name: "demo-vip".to_string(),
                requests_per_second: 100,
                burst_size: 150,
                key_by: RateLimitKeyBy::ApiKey,
                scope: RateLimitScope::ClusterDivided,
            })
            .await?;

        self.create_route(CreateRouteInput {
            name: "demo-route".to_string(),
            path_prefix: "/api/v1/demo".to_string(),
            strip_prefix: true,
            upstream_id: upstream.id,
            rate_limit_policy_id: Some(public_policy.id),
            require_api_key: false,
            timeout_ms: 5000,
            priority: 10,
            enabled: true,
        })
        .await?;

        self.create_route(CreateRouteInput {
            name: "protected-route".to_string(),
            path_prefix: "/api/v1/protected".to_string(),
            strip_prefix: true,
            upstream_id: upstream.id,
            rate_limit_policy_id: Some(public_policy.id),
            require_api_key: true,
            timeout_ms: 5000,
            priority: 20,
            enabled: true,
        })
        .await?;

        self.create_api_key(CreateApiKeyInput {
            client_name: "demo-client".to_string(),
            raw_key: Some("demo-secret-key-123".to_string()),
            rate_limit_policy_id: Some(vip_policy.id),
            enabled: true,
        })
        .await?;

        tracing::info!("seeded initial demo configuration into PostgreSQL");
        Ok(())
    }
}
