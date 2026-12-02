use crate::balancer::LoadBalancerRegistry;
use dashmap::DashMap;
use serde_json::{Value, json};
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};

pub const LATENCY_BUCKETS_SECS: &[f64] = &[
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 5.0,
];

const MAX_STATUS_CODES: usize = 600;

pub struct GatewayMetrics {
    pub total_requests: AtomicU64,
    pub rate_limited_requests: AtomicU64,
    pub upstream_errors: AtomicU64,
    pub latency_count: AtomicU64,
    pub latency_sum_us: AtomicU64,
    latency_buckets: Box<[AtomicU64]>,
    status_counts: Box<[AtomicU64]>,
    requests_by_route: DashMap<String, AtomicU64>,
}

impl Default for GatewayMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl GatewayMetrics {
    pub fn new() -> Self {
        let latency_buckets = LATENCY_BUCKETS_SECS
            .iter()
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let status_counts = (0..MAX_STATUS_CODES)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();

        Self {
            total_requests: AtomicU64::new(0),
            rate_limited_requests: AtomicU64::new(0),
            upstream_errors: AtomicU64::new(0),
            latency_count: AtomicU64::new(0),
            latency_sum_us: AtomicU64::new(0),
            latency_buckets,
            status_counts,
            requests_by_route: DashMap::new(),
        }
    }

    pub fn record_request(&self, route_name: Option<&str>, status: u16, duration_us: u64) {
        self.total_requests.fetch_add(1, Ordering::Relaxed);
        self.latency_count.fetch_add(1, Ordering::Relaxed);
        self.latency_sum_us.fetch_add(duration_us, Ordering::Relaxed);

        let secs = duration_us as f64 / 1_000_000.0;
        for (idx, bound) in LATENCY_BUCKETS_SECS.iter().enumerate() {
            if secs <= *bound {
                self.latency_buckets[idx].fetch_add(1, Ordering::Relaxed);
            }
        }

        if let Some(slot) = self.status_counts.get(status as usize) {
            slot.fetch_add(1, Ordering::Relaxed);
        }

        let route_label = route_name.unwrap_or("unmatched");
        if let Some(entry) = self.requests_by_route.get(route_label) {
            entry.value().fetch_add(1, Ordering::Relaxed);
        } else {
            self.requests_by_route
                .entry(route_label.to_string())
                .or_insert_with(|| AtomicU64::new(0))
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_rate_limited(&self) {
        self.rate_limited_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_upstream_error(&self) {
        self.upstream_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn render_prometheus(&self, lb: &LoadBalancerRegistry, active_replicas: u32) -> String {
        let mut out = String::with_capacity(2048);
        let total = self.total_requests.load(Ordering::Relaxed);
        let rate_limited = self.rate_limited_requests.load(Ordering::Relaxed);
        let upstream_errors = self.upstream_errors.load(Ordering::Relaxed);
        let count = self.latency_count.load(Ordering::Relaxed);
        let sum_secs = self.latency_sum_us.load(Ordering::Relaxed) as f64 / 1_000_000.0;

        let _ = writeln!(out, "# HELP gateway_requests_total Total HTTP requests processed.");
        let _ = writeln!(out, "# TYPE gateway_requests_total counter");
        let _ = writeln!(out, "gateway_requests_total {total}");

        let _ = writeln!(out, "# HELP gateway_rate_limited_total Total requests rejected with HTTP 429.");
        let _ = writeln!(out, "# TYPE gateway_rate_limited_total counter");
        let _ = writeln!(out, "gateway_rate_limited_total {rate_limited}");

        let _ = writeln!(out, "# HELP gateway_upstream_errors_total Total upstream proxy transport/5xx errors.");
        let _ = writeln!(out, "# TYPE gateway_upstream_errors_total counter");
        let _ = writeln!(out, "gateway_upstream_errors_total {upstream_errors}");

        let _ = writeln!(out, "# HELP gateway_active_replicas Active gateway replicas observed via heartbeat.");
        let _ = writeln!(out, "# TYPE gateway_active_replicas gauge");
        let _ = writeln!(out, "gateway_active_replicas {active_replicas}");

        let _ = writeln!(out, "# HELP gateway_requests_by_status_total Requests grouped by HTTP status code.");
        let _ = writeln!(out, "# TYPE gateway_requests_by_status_total counter");
        for (status, counter) in self.status_counts.iter().enumerate() {
            let val = counter.load(Ordering::Relaxed);
            if val > 0 {
                let _ = writeln!(out, "gateway_requests_by_status_total{{status=\"{status}\"}} {val}");
            }
        }

        let _ = writeln!(out, "# HELP gateway_requests_by_route_total Requests grouped by route name.");
        let _ = writeln!(out, "# TYPE gateway_requests_by_route_total counter");
        for entry in &self.requests_by_route {
            let val = entry.value().load(Ordering::Relaxed);
            let _ = writeln!(
                out,
                "gateway_requests_by_route_total{{route=\"{}\"}} {val}",
                entry.key()
            );
        }

        let _ = writeln!(out, "# HELP gateway_request_duration_seconds HTTP request duration histogram.");
        let _ = writeln!(out, "# TYPE gateway_request_duration_seconds histogram");
        for (idx, bound) in LATENCY_BUCKETS_SECS.iter().enumerate() {
            let val = self.latency_buckets[idx].load(Ordering::Relaxed);
            let _ = writeln!(
                out,
                "gateway_request_duration_seconds_bucket{{le=\"{bound}\"}} {val}"
            );
        }
        let _ = writeln!(out, "gateway_request_duration_seconds_bucket{{le=\"+Inf\"}} {count}");
        let _ = writeln!(out, "gateway_request_duration_seconds_sum {sum_secs:.6}");
        let _ = writeln!(out, "gateway_request_duration_seconds_count {count}");

        let _ = writeln!(out, "# HELP gateway_upstream_node_healthy Upstream node health status (1=healthy, 0=unhealthy).");
        let _ = writeln!(out, "# TYPE gateway_upstream_node_healthy gauge");
        for upstream in lb.all_stats() {
            for node in upstream.nodes {
                let h = u8::from(node.healthy);
                let _ = writeln!(
                    out,
                    "gateway_upstream_node_healthy{{upstream=\"{}\",address=\"{}\"}} {h}",
                    upstream.upstream_name, node.address
                );
                let _ = writeln!(
                    out,
                    "gateway_upstream_node_ewma_latency_us{{upstream=\"{}\",address=\"{}\"}} {}",
                    upstream.upstream_name, node.address, node.ewma_latency_us
                );
                let _ = writeln!(
                    out,
                    "gateway_upstream_node_requests_total{{upstream=\"{}\",address=\"{}\"}} {}",
                    upstream.upstream_name, node.address, node.total_requests
                );
            }
        }

        out
    }

    pub fn render_json(&self, lb: &LoadBalancerRegistry, active_replicas: u32) -> Value {
        let mut by_status = serde_json::Map::new();
        for (status, counter) in self.status_counts.iter().enumerate() {
            let val = counter.load(Ordering::Relaxed);
            if val > 0 {
                by_status.insert(status.to_string(), json!(val));
            }
        }
        let by_route: serde_json::Map<String, Value> = self
            .requests_by_route
            .iter()
            .map(|e| (e.key().clone(), json!(e.value().load(Ordering::Relaxed))))
            .collect();
        let count = self.latency_count.load(Ordering::Relaxed);
        let avg_latency_ms = if count > 0 {
            (self.latency_sum_us.load(Ordering::Relaxed) as f64 / count as f64) / 1000.0
        } else {
            0.0
        };

        json!({
            "total_requests": self.total_requests.load(Ordering::Relaxed),
            "rate_limited_requests": self.rate_limited_requests.load(Ordering::Relaxed),
            "upstream_errors": self.upstream_errors.load(Ordering::Relaxed),
            "active_replicas": active_replicas,
            "avg_latency_ms": avg_latency_ms,
            "requests_by_status": by_status,
            "requests_by_route": by_route,
            "upstreams": lb.all_stats(),
        })
    }
}
