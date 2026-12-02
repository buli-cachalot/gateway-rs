use crate::models::{GatewayConfigSnapshot, LbStrategy, UpstreamBundle, UpstreamNode};
use dashmap::DashMap;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use uuid::Uuid;

#[derive(Debug)]
pub struct NodeRuntimeState {
    pub node_id: Uuid,
    pub address: String,
    pub base_url: String,
    pub authority: Option<String>,
    pub weight: AtomicU32,
    pub enabled: AtomicBool,
    pub healthy: AtomicBool,
    pub consecutive_failures: AtomicU32,
    pub consecutive_successes: AtomicU32,
    pub active_connections: AtomicU64,
    pub ewma_latency_us: AtomicU64,
    pub total_requests: AtomicU64,
    pub total_errors: AtomicU64,
}

fn extract_authority(addr: &str) -> Option<String> {
    let without_scheme = addr
        .strip_prefix("http://")
        .or_else(|| addr.strip_prefix("https://"))
        .unwrap_or(addr);
    let auth = without_scheme.split('/').next()?.trim();
    if auth.is_empty() {
        None
    } else {
        Some(auth.to_string())
    }
}

impl NodeRuntimeState {
    pub fn from_node(node: &UpstreamNode) -> Self {
        let base_url = node.address.trim_end_matches('/').to_string();
        let authority = extract_authority(&base_url);
        Self {
            node_id: node.id,
            address: node.address.clone(),
            base_url,
            authority,
            weight: AtomicU32::new(node.weight.max(1)),
            enabled: AtomicBool::new(node.enabled),
            healthy: AtomicBool::new(true),
            consecutive_failures: AtomicU32::new(0),
            consecutive_successes: AtomicU32::new(0),
            active_connections: AtomicU64::new(0),
            ewma_latency_us: AtomicU64::new(1_000),
            total_requests: AtomicU64::new(0),
            total_errors: AtomicU64::new(0),
        }
    }

    pub fn is_available(&self) -> bool {
        self.enabled.load(Ordering::Acquire) && self.healthy.load(Ordering::Acquire)
    }

    pub fn snapshot(&self) -> NodeStatsSnapshot {
        NodeStatsSnapshot {
            node_id: self.node_id,
            address: self.address.clone(),
            weight: self.weight.load(Ordering::Acquire),
            enabled: self.enabled.load(Ordering::Acquire),
            healthy: self.healthy.load(Ordering::Acquire),
            active_connections: self.active_connections.load(Ordering::Acquire),
            ewma_latency_us: self.ewma_latency_us.load(Ordering::Acquire),
            total_requests: self.total_requests.load(Ordering::Acquire),
            total_errors: self.total_errors.load(Ordering::Acquire),
        }
    }

    fn update_ewma(&self, sample_us: u64) {
        let clamped = sample_us.max(1);
        let mut prev = self.ewma_latency_us.load(Ordering::Acquire);
        loop {
            let next = (clamped + prev.saturating_mul(3)) / 4;
            match self.ewma_latency_us.compare_exchange_weak(
                prev,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => prev = actual,
            }
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct NodeStatsSnapshot {
    pub node_id: Uuid,
    pub address: String,
    pub weight: u32,
    pub enabled: bool,
    pub healthy: bool,
    pub active_connections: u64,
    pub ewma_latency_us: u64,
    pub total_requests: u64,
    pub total_errors: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct UpstreamRuntimeStats {
    pub upstream_id: Uuid,
    pub upstream_name: String,
    pub lb_strategy: LbStrategy,
    pub nodes: Vec<NodeStatsSnapshot>,
}

pub struct NodeGuard {
    state: Arc<NodeRuntimeState>,
    finished: bool,
}

impl NodeGuard {
    fn acquire(state: Arc<NodeRuntimeState>) -> Self {
        state.active_connections.fetch_add(1, Ordering::AcqRel);
        Self {
            state,
            finished: false,
        }
    }

    pub fn node_id(&self) -> Uuid {
        self.state.node_id
    }

    pub fn address(&self) -> &str {
        &self.state.address
    }

    pub fn base_url(&self) -> &str {
        &self.state.base_url
    }

    pub fn authority(&self) -> Option<&str> {
        self.state.authority.as_deref()
    }

    pub fn finish(mut self, latency_us: u64, is_error: bool) {
        self.finished = true;
        self.state.active_connections.fetch_sub(1, Ordering::AcqRel);
        self.state.total_requests.fetch_add(1, Ordering::Relaxed);
        if is_error {
            self.state.total_errors.fetch_add(1, Ordering::Relaxed);
        }
        self.state.update_ewma(latency_us);
    }
}

impl Drop for NodeGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.state.active_connections.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

pub trait LoadBalancingStrategy: Send + Sync {
    fn select(
        &self,
        nodes: &[Arc<NodeRuntimeState>],
        exclude_node: Option<Uuid>,
        counter: &AtomicUsize,
    ) -> Option<Arc<NodeRuntimeState>>;
}

#[derive(Debug, Default)]
pub struct WeightedRoundRobin;

impl LoadBalancingStrategy for WeightedRoundRobin {
    fn select(
        &self,
        nodes: &[Arc<NodeRuntimeState>],
        exclude_node: Option<Uuid>,
        counter: &AtomicUsize,
    ) -> Option<Arc<NodeRuntimeState>> {
        let total_weight: usize = nodes
            .iter()
            .filter(|n| n.is_available() && Some(n.node_id) != exclude_node)
            .map(|n| n.weight.load(Ordering::Acquire).max(1) as usize)
            .sum();
        if total_weight == 0 {
            return None;
        }
        let slot = counter.fetch_add(1, Ordering::Relaxed) % total_weight;
        let mut acc = 0usize;
        for node in nodes {
            if !node.is_available() || Some(node.node_id) == exclude_node {
                continue;
            }
            acc += node.weight.load(Ordering::Acquire).max(1) as usize;
            if slot < acc {
                return Some(node.clone());
            }
        }
        None
    }
}

#[derive(Debug, Default)]
pub struct LeastConnections;

impl LoadBalancingStrategy for LeastConnections {
    fn select(
        &self,
        nodes: &[Arc<NodeRuntimeState>],
        exclude_node: Option<Uuid>,
        counter: &AtomicUsize,
    ) -> Option<Arc<NodeRuntimeState>> {
        if nodes.is_empty() {
            return None;
        }
        let start = counter.fetch_add(1, Ordering::Relaxed) % nodes.len();
        let mut best_idx: Option<usize> = None;
        let mut best_score = f64::INFINITY;
        for offset in 0..nodes.len() {
            let idx = (start + offset) % nodes.len();
            let node = &nodes[idx];
            if !node.is_available() || Some(node.node_id) == exclude_node {
                continue;
            }
            let conns = node.active_connections.load(Ordering::Acquire) as f64;
            let weight = node.weight.load(Ordering::Acquire).max(1) as f64;
            let score = (conns + 1.0) / weight;
            if score < best_score {
                best_score = score;
                best_idx = Some(idx);
            }
        }
        best_idx.map(|i| nodes[i].clone())
    }
}

#[derive(Debug, Default)]
pub struct AdaptiveEwma;

impl LoadBalancingStrategy for AdaptiveEwma {
    fn select(
        &self,
        nodes: &[Arc<NodeRuntimeState>],
        exclude_node: Option<Uuid>,
        counter: &AtomicUsize,
    ) -> Option<Arc<NodeRuntimeState>> {
        if nodes.is_empty() {
            return None;
        }
        let start = counter.fetch_add(1, Ordering::Relaxed) % nodes.len();
        let mut best_idx: Option<usize> = None;
        let mut best_score = f64::INFINITY;
        for offset in 0..nodes.len() {
            let idx = (start + offset) % nodes.len();
            let node = &nodes[idx];
            if !node.is_available() || Some(node.node_id) == exclude_node {
                continue;
            }
            let conns = node.active_connections.load(Ordering::Acquire) as f64;
            let ewma = node.ewma_latency_us.load(Ordering::Acquire).max(100) as f64;
            let weight = node.weight.load(Ordering::Acquire).max(1) as f64;
            let score = ((conns + 1.0) * ewma) / weight;
            if score < best_score {
                best_score = score;
                best_idx = Some(idx);
            }
        }
        best_idx.map(|i| nodes[i].clone())
    }
}

fn strategy_impl(strategy: LbStrategy) -> Arc<dyn LoadBalancingStrategy> {
    match strategy {
        LbStrategy::WeightedRoundRobin => Arc::new(WeightedRoundRobin),
        LbStrategy::LeastConnections => Arc::new(LeastConnections),
        LbStrategy::AdaptiveEwma => Arc::new(AdaptiveEwma),
    }
}

struct UpstreamPool {
    upstream_id: Uuid,
    upstream_name: String,
    lb_strategy: LbStrategy,
    strategy: Arc<dyn LoadBalancingStrategy>,
    counter: AtomicUsize,
    nodes: Vec<Arc<NodeRuntimeState>>,
}

impl UpstreamPool {
    fn from_bundle(bundle: &UpstreamBundle, existing: Option<&UpstreamPool>) -> Self {
        let existing_by_id: HashMap<Uuid, &Arc<NodeRuntimeState>> = existing
            .map(|pool| pool.nodes.iter().map(|n| (n.node_id, n)).collect())
            .unwrap_or_default();

        let nodes = bundle
            .nodes
            .iter()
            .map(|node| {
                if let Some(prev) = existing_by_id.get(&node.id)
                    && prev.address == node.address
                {
                    prev.weight.store(node.weight.max(1), Ordering::Release);
                    prev.enabled.store(node.enabled, Ordering::Release);
                    return (*prev).clone();
                }
                Arc::new(NodeRuntimeState::from_node(node))
            })
            .collect();

        Self {
            upstream_id: bundle.upstream.id,
            upstream_name: bundle.upstream.name.clone(),
            lb_strategy: bundle.upstream.lb_strategy,
            strategy: strategy_impl(bundle.upstream.lb_strategy),
            counter: AtomicUsize::new(0),
            nodes,
        }
    }

    fn select_node(&self, exclude_node: Option<Uuid>) -> Option<NodeGuard> {
        self.strategy
            .select(&self.nodes, exclude_node, &self.counter)
            .map(NodeGuard::acquire)
    }

    fn stats(&self) -> UpstreamRuntimeStats {
        UpstreamRuntimeStats {
            upstream_id: self.upstream_id,
            upstream_name: self.upstream_name.clone(),
            lb_strategy: self.lb_strategy,
            nodes: self.nodes.iter().map(|n| n.snapshot()).collect(),
        }
    }
}

#[derive(Default)]
pub struct LoadBalancerRegistry {
    pools: DashMap<Uuid, Arc<UpstreamPool>>,
}

impl LoadBalancerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn reconcile(&self, snapshot: &GatewayConfigSnapshot) {
        let active_ids: HashSet<Uuid> = snapshot.upstreams.keys().copied().collect();
        self.pools.retain(|id, _| active_ids.contains(id));

        for (id, bundle) in &snapshot.upstreams {
            let existing = self.pools.get(id).map(|entry| entry.value().clone());
            let updated = Arc::new(UpstreamPool::from_bundle(bundle, existing.as_deref()));
            self.pools.insert(*id, updated);
        }
    }

    pub fn select_node(&self, upstream_id: Uuid, exclude_node: Option<Uuid>) -> Option<NodeGuard> {
        let pool = self.pools.get(&upstream_id)?.value().clone();
        pool.select_node(exclude_node)
    }

    pub fn nodes_for_upstream(&self, upstream_id: Uuid) -> Vec<Arc<NodeRuntimeState>> {
        self.pools
            .get(&upstream_id)
            .map(|entry| entry.value().nodes.clone())
            .unwrap_or_default()
    }

    pub fn record_health_result(
        &self,
        upstream_id: Uuid,
        node_id: Uuid,
        ok: bool,
        healthy_threshold: u32,
        unhealthy_threshold: u32,
    ) -> Option<bool> {
        let pool = self.pools.get(&upstream_id)?.value().clone();
        let node = pool.nodes.iter().find(|n| n.node_id == node_id)?;
        let was_healthy = node.healthy.load(Ordering::Acquire);

        if ok {
            node.consecutive_failures.store(0, Ordering::Release);
            let succ = node.consecutive_successes.fetch_add(1, Ordering::AcqRel) + 1;
            if !was_healthy && succ >= healthy_threshold.max(1) {
                node.healthy.store(true, Ordering::Release);
                return Some(true);
            }
        } else {
            node.consecutive_successes.store(0, Ordering::Release);
            let fails = node.consecutive_failures.fetch_add(1, Ordering::AcqRel) + 1;
            if was_healthy && fails >= unhealthy_threshold.max(1) {
                node.healthy.store(false, Ordering::Release);
                return Some(false);
            }
        }
        None
    }

    pub fn all_stats(&self) -> Vec<UpstreamRuntimeStats> {
        self.pools.iter().map(|entry| entry.value().stats()).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::Upstream;
    use chrono::Utc;

    fn make_node(upstream_id: Uuid, addr: &str, weight: u32) -> UpstreamNode {
        UpstreamNode {
            id: Uuid::new_v4(),
            upstream_id,
            address: addr.to_string(),
            weight,
            enabled: true,
            created_at: Utc::now(),
        }
    }

    fn make_bundle(strategy: LbStrategy, weights: &[u32]) -> (Uuid, UpstreamBundle, Vec<Uuid>) {
        let uid = Uuid::new_v4();
        let now = Utc::now();
        let upstream = Upstream {
            id: uid,
            name: "test".to_string(),
            lb_strategy: strategy,
            health_check_path: "/health".to_string(),
            health_check_interval_ms: 5000,
            health_check_timeout_ms: 1000,
            unhealthy_threshold: 2,
            healthy_threshold: 2,
            created_at: now,
            updated_at: now,
        };
        let nodes: Vec<UpstreamNode> = weights
            .iter()
            .enumerate()
            .map(|(i, w)| make_node(uid, &format!("http://127.0.0.1:900{i}"), *w))
            .collect();
        let ids = nodes.iter().map(|n| n.id).collect();
        (uid, UpstreamBundle { upstream, nodes }, ids)
    }

    #[test]
    fn weighted_round_robin_distributes_by_weight() {
        let (uid, bundle, ids) = make_bundle(LbStrategy::WeightedRoundRobin, &[3, 1]);
        let snap = GatewayConfigSnapshot::build(
            1,
            1,
            vec![],
            vec![bundle.upstream],
            bundle.nodes,
            vec![],
            vec![],
        );
        let reg = LoadBalancerRegistry::new();
        reg.reconcile(&snap);

        let mut counts: HashMap<Uuid, usize> = HashMap::new();
        for _ in 0..40 {
            let g = reg.select_node(uid, None).unwrap();
            *counts.entry(g.node_id()).or_default() += 1;
            g.finish(500, false);
        }
        assert_eq!(counts[&ids[0]], 30);
        assert_eq!(counts[&ids[1]], 10);
    }

    #[test]
    fn least_connections_avoids_busy_node() {
        let (uid, bundle, ids) = make_bundle(LbStrategy::LeastConnections, &[1, 1]);
        let snap = GatewayConfigSnapshot::build(
            1,
            1,
            vec![],
            vec![bundle.upstream],
            bundle.nodes,
            vec![],
            vec![],
        );
        let reg = LoadBalancerRegistry::new();
        reg.reconcile(&snap);

        let busy = reg.select_node(uid, None).unwrap();
        let busy_id = busy.node_id();
        let second = reg.select_node(uid, None).unwrap();
        assert_ne!(second.node_id(), busy_id);
        assert!(ids.contains(&second.node_id()));
    }

    #[test]
    fn adaptive_ewma_prefers_faster_node_and_skips_unhealthy() {
        let (uid, bundle, ids) = make_bundle(LbStrategy::AdaptiveEwma, &[1, 1]);
        let snap = GatewayConfigSnapshot::build(
            1,
            1,
            vec![],
            vec![bundle.upstream],
            bundle.nodes,
            vec![],
            vec![],
        );
        let reg = LoadBalancerRegistry::new();
        reg.reconcile(&snap);

        // Drive node 0 to high latency, node 1 to low latency
        for node in reg.nodes_for_upstream(uid) {
            if node.node_id == ids[0] {
                node.ewma_latency_us.store(80_000, Ordering::Release);
            } else {
                node.ewma_latency_us.store(500, Ordering::Release);
            }
        }

        for _ in 0..5 {
            let g = reg.select_node(uid, None).unwrap();
            assert_eq!(g.node_id(), ids[1]);
            g.finish(500, false);
        }

        // Mark node 1 unhealthy after 2 failures
        assert_eq!(reg.record_health_result(uid, ids[1], false, 2, 2), None);
        assert_eq!(
            reg.record_health_result(uid, ids[1], false, 2, 2),
            Some(false)
        );

        let fallback = reg.select_node(uid, None).unwrap();
        assert_eq!(fallback.node_id(), ids[0]);

        // Recover node 1 after 2 successes
        assert_eq!(reg.record_health_result(uid, ids[1], true, 2, 2), None);
        assert_eq!(
            reg.record_health_result(uid, ids[1], true, 2, 2),
            Some(true)
        );
        let recovered = reg.select_node(uid, None).unwrap();
        assert_eq!(recovered.node_id(), ids[1]);
    }
}
