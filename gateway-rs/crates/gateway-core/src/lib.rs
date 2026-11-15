pub mod balancer;
pub mod metrics;
pub mod models;
pub mod rate_limiter;

use arc_swap::ArcSwap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

pub use balancer::{
    AdaptiveEwma, LeastConnections, LoadBalancerRegistry, LoadBalancingStrategy, NodeGuard,
    NodeRuntimeState, NodeStatsSnapshot, UpstreamRuntimeStats, WeightedRoundRobin,
};
pub use metrics::GatewayMetrics;
pub use models::{
    ApiKeyRecord, GatewayConfigSnapshot, LbStrategy, RateLimitKeyBy, RateLimitPolicy,
    RateLimitScope, Route, Upstream, UpstreamBundle, UpstreamNode, api_key_prefix, hash_api_key,
};
pub use rate_limiter::{GovernorRateLimiter, RateLimitBackend, RateLimitDecision};

pub struct GatewayRuntime {
    pub instance_id: String,
    pub snapshot: Arc<ArcSwap<GatewayConfigSnapshot>>,
    pub lb_registry: Arc<LoadBalancerRegistry>,
    pub rate_limiter: Arc<GovernorRateLimiter>,
    pub metrics: Arc<GatewayMetrics>,
    pub ready: AtomicBool,
}

impl GatewayRuntime {
    pub fn new(instance_id: impl Into<String>, initial_snapshot: GatewayConfigSnapshot) -> Self {
        let lb_registry = Arc::new(LoadBalancerRegistry::new());
        lb_registry.reconcile(&initial_snapshot);
        Self {
            instance_id: instance_id.into(),
            snapshot: Arc::new(ArcSwap::from_pointee(initial_snapshot)),
            lb_registry,
            rate_limiter: Arc::new(GovernorRateLimiter::new()),
            metrics: Arc::new(GatewayMetrics::new()),
            ready: AtomicBool::new(false),
        }
    }

    pub fn apply_snapshot(&self, snapshot: GatewayConfigSnapshot) {
        self.lb_registry.reconcile(&snapshot);
        let active_policy_ids = snapshot.rate_limit_policies.keys().copied().collect();
        self.rate_limiter.gc_stale(&active_policy_ids);
        self.snapshot.store(Arc::new(snapshot));
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }
}
