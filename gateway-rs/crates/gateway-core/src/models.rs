use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::cmp::Reverse;
use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum LbStrategy {
    WeightedRoundRobin,
    LeastConnections,
    #[default]
    AdaptiveEwma,
}

impl fmt::Display for LbStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WeightedRoundRobin => write!(f, "weighted_round_robin"),
            Self::LeastConnections => write!(f, "least_connections"),
            Self::AdaptiveEwma => write!(f, "adaptive_ewma"),
        }
    }
}

impl FromStr for LbStrategy {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "weighted_round_robin" => Ok(Self::WeightedRoundRobin),
            "least_connections" => Ok(Self::LeastConnections),
            "adaptive_ewma" => Ok(Self::AdaptiveEwma),
            other => Err(format!("unknown lb_strategy: {other}")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RateLimitKeyBy {
    #[default]
    Ip,
    ApiKey,
    Global,
}

impl fmt::Display for RateLimitKeyBy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ip => write!(f, "ip"),
            Self::ApiKey => write!(f, "api_key"),
            Self::Global => write!(f, "global"),
        }
    }
}

impl FromStr for RateLimitKeyBy {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "ip" => Ok(Self::Ip),
            "api_key" => Ok(Self::ApiKey),
            "global" => Ok(Self::Global),
            other => Err(format!("unknown rate limit key_by: {other}")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RateLimitScope {
    PerInstance,
    #[default]
    ClusterDivided,
}

impl fmt::Display for RateLimitScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PerInstance => write!(f, "per_instance"),
            Self::ClusterDivided => write!(f, "cluster_divided"),
        }
    }
}

impl FromStr for RateLimitScope {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "per_instance" => Ok(Self::PerInstance),
            "cluster_divided" => Ok(Self::ClusterDivided),
            other => Err(format!("unknown rate limit scope: {other}")),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Upstream {
    pub id: Uuid,
    pub name: String,
    pub lb_strategy: LbStrategy,
    pub health_check_path: String,
    pub health_check_interval_ms: u64,
    pub health_check_timeout_ms: u64,
    pub unhealthy_threshold: u32,
    pub healthy_threshold: u32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpstreamNode {
    pub id: Uuid,
    pub upstream_id: Uuid,
    pub address: String,
    pub weight: u32,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpstreamBundle {
    pub upstream: Upstream,
    pub nodes: Vec<UpstreamNode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitPolicy {
    pub id: Uuid,
    pub name: String,
    pub requests_per_second: u32,
    pub burst_size: u32,
    pub key_by: RateLimitKeyBy,
    pub scope: RateLimitScope,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Route {
    pub id: Uuid,
    pub name: String,
    pub path_prefix: String,
    pub strip_prefix: bool,
    pub upstream_id: Uuid,
    pub rate_limit_policy_id: Option<Uuid>,
    pub require_api_key: bool,
    pub timeout_ms: u64,
    pub priority: i32,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiKeyRecord {
    pub id: Uuid,
    pub key_prefix: String,
    #[serde(skip_serializing)]
    pub key_hash: String,
    pub client_name: String,
    pub rate_limit_policy_id: Option<Uuid>,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default)]
pub struct GatewayConfigSnapshot {
    pub version: u64,
    pub active_replicas: u32,
    pub routes: Vec<Arc<Route>>,
    pub upstreams: HashMap<Uuid, Arc<UpstreamBundle>>,
    pub rate_limit_policies: HashMap<Uuid, Arc<RateLimitPolicy>>,
    pub api_keys_by_hash: HashMap<String, Arc<ApiKeyRecord>>,
}

impl GatewayConfigSnapshot {
    pub fn build(
        version: u64,
        active_replicas: u32,
        mut routes: Vec<Route>,
        upstreams: Vec<Upstream>,
        nodes: Vec<UpstreamNode>,
        policies: Vec<RateLimitPolicy>,
        api_keys: Vec<ApiKeyRecord>,
    ) -> Self {
        routes.retain(|r| r.enabled);
        routes.sort_by_key(|r| (Reverse(r.priority), Reverse(r.path_prefix.len())));
        let routes = routes.into_iter().map(Arc::new).collect();

        let mut nodes_by_upstream: HashMap<Uuid, Vec<UpstreamNode>> = HashMap::new();
        for node in nodes {
            nodes_by_upstream
                .entry(node.upstream_id)
                .or_default()
                .push(node);
        }

        let upstreams_map = upstreams
            .into_iter()
            .map(|upstream| {
                let id = upstream.id;
                let upstream_nodes = nodes_by_upstream.remove(&id).unwrap_or_default();
                (
                    id,
                    Arc::new(UpstreamBundle {
                        upstream,
                        nodes: upstream_nodes,
                    }),
                )
            })
            .collect();

        let policies_map = policies.into_iter().map(|p| (p.id, Arc::new(p))).collect();

        let keys_map = api_keys
            .into_iter()
            .filter(|k| k.enabled)
            .map(|k| (k.key_hash.clone(), Arc::new(k)))
            .collect();

        Self {
            version,
            active_replicas: active_replicas.max(1),
            routes,
            upstreams: upstreams_map,
            rate_limit_policies: policies_map,
            api_keys_by_hash: keys_map,
        }
    }

    pub fn match_route(&self, path: &str) -> Option<&Arc<Route>> {
        self.routes
            .iter()
            .find(|route| prefix_matches(&route.path_prefix, path))
    }

    pub fn with_active_replicas(&self, active_replicas: u32) -> Self {
        let mut cloned = self.clone();
        cloned.active_replicas = active_replicas.max(1);
        cloned
    }
}

pub fn prefix_matches(prefix: &str, path: &str) -> bool {
    let norm = prefix.trim_end_matches('/');
    if norm.is_empty() {
        return true;
    }
    if path == norm {
        return true;
    }
    path.starts_with(norm) && path.as_bytes().get(norm.len()) == Some(&b'/')
}

pub fn hash_api_key(raw: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw.as_bytes());
    hex::encode(hasher.finalize())
}

pub fn api_key_prefix(raw: &str) -> String {
    raw.chars().take(8).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_route(name: &str, prefix: &str, priority: i32, enabled: bool) -> Route {
        let now = Utc::now();
        Route {
            id: Uuid::new_v4(),
            name: name.to_string(),
            path_prefix: prefix.to_string(),
            strip_prefix: false,
            upstream_id: Uuid::new_v4(),
            rate_limit_policy_id: None,
            require_api_key: false,
            timeout_ms: 5000,
            priority,
            enabled,
            created_at: now,
            updated_at: now,
        }
    }

    #[test]
    fn route_matching_respects_boundaries_and_priority() {
        let routes = vec![
            sample_route("root", "/", 0, true),
            sample_route("api", "/api", 0, true),
            sample_route("api_v1", "/api/v1", 0, true),
            sample_route("disabled", "/api/v1/secret", 100, false),
            sample_route("high_prio", "/api/special", 10, true),
        ];
        let snap = GatewayConfigSnapshot::build(1, 1, routes, vec![], vec![], vec![], vec![]);

        assert_eq!(snap.match_route("/api/v1/users").unwrap().name, "api_v1");
        assert_eq!(snap.match_route("/api").unwrap().name, "api");
        assert_eq!(snap.match_route("/apiv2").unwrap().name, "root");
        assert_eq!(snap.match_route("/api/v1/secret").unwrap().name, "api_v1");
        assert_eq!(snap.match_route("/api/special/x").unwrap().name, "high_prio");
    }

    #[test]
    fn api_key_hashing_is_deterministic() {
        let h1 = hash_api_key("secret-123");
        let h2 = hash_api_key("secret-123");
        let h3 = hash_api_key("secret-456");
        assert_eq!(h1, h2);
        assert_ne!(h1, h3);
        assert_eq!(h1.len(), 64);
        assert_eq!(api_key_prefix("secret-123"), "secret-1");
    }
}
