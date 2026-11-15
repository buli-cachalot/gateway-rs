use crate::models::{RateLimitPolicy, RateLimitScope};
use dashmap::DashMap;
use governor::clock::{Clock, DefaultClock};
use governor::{DefaultKeyedRateLimiter, Quota, RateLimiter};
use std::collections::HashSet;
use std::num::NonZeroU32;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RateLimitDecision {
    Allowed {
        configured_rps: u32,
        effective_rps: u32,
        scope: RateLimitScope,
    },
    Denied {
        configured_rps: u32,
        effective_rps: u32,
        scope: RateLimitScope,
        retry_after_secs: u64,
    },
}

pub trait RateLimitBackend: Send + Sync {
    fn check(
        &self,
        policy: &RateLimitPolicy,
        key: &str,
        active_replicas: u32,
    ) -> RateLimitDecision;
}

#[derive(Default)]
pub struct GovernorRateLimiter {
    limiters: DashMap<(Uuid, u32, u32), Arc<DefaultKeyedRateLimiter<String>>>,
}

impl GovernorRateLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn effective_limits(policy: &RateLimitPolicy, active_replicas: u32) -> (u32, u32) {
        let replicas = active_replicas.max(1);
        match policy.scope {
            RateLimitScope::PerInstance => {
                (policy.requests_per_second.max(1), policy.burst_size.max(1))
            }
            RateLimitScope::ClusterDivided => (
                policy.requests_per_second.max(1).div_ceil(replicas).max(1),
                policy.burst_size.max(1).div_ceil(replicas).max(1),
            ),
        }
    }

    pub fn gc_stale(&self, active_policy_ids: &HashSet<Uuid>) {
        self.limiters
            .retain(|(policy_id, _, _), _| active_policy_ids.contains(policy_id));
    }

    fn get_or_create(
        &self,
        policy_id: Uuid,
        effective_rps: u32,
        effective_burst: u32,
    ) -> Arc<DefaultKeyedRateLimiter<String>> {
        let cache_key = (policy_id, effective_rps, effective_burst);
        if let Some(existing) = self.limiters.get(&cache_key) {
            return existing.value().clone();
        }
        let rps_nz = NonZeroU32::new(effective_rps.max(1)).expect("effective_rps >= 1");
        let burst_nz = NonZeroU32::new(effective_burst.max(1)).expect("effective_burst >= 1");
        let quota = Quota::per_second(rps_nz).allow_burst(burst_nz);
        let limiter = Arc::new(RateLimiter::keyed(quota));
        self.limiters
            .entry(cache_key)
            .or_insert_with(|| limiter.clone())
            .value()
            .clone()
    }
}

impl RateLimitBackend for GovernorRateLimiter {
    fn check(
        &self,
        policy: &RateLimitPolicy,
        key: &str,
        active_replicas: u32,
    ) -> RateLimitDecision {
        let (effective_rps, effective_burst) = Self::effective_limits(policy, active_replicas);
        let limiter = self.get_or_create(policy.id, effective_rps, effective_burst);
        let owned_key = key.to_string();

        match limiter.check_key(&owned_key) {
            Ok(()) => RateLimitDecision::Allowed {
                configured_rps: policy.requests_per_second,
                effective_rps,
                scope: policy.scope,
            },
            Err(not_until) => {
                let wait = not_until.wait_time_from(DefaultClock::default().now());
                let retry_after_secs = if wait.subsec_nanos() > 0 {
                    wait.as_secs().saturating_add(1)
                } else {
                    wait.as_secs().max(1)
                };
                RateLimitDecision::Denied {
                    configured_rps: policy.requests_per_second,
                    effective_rps,
                    scope: policy.scope,
                    retry_after_secs,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::RateLimitKeyBy;
    use chrono::Utc;

    fn sample_policy(rps: u32, burst: u32, scope: RateLimitScope) -> RateLimitPolicy {
        let now = Utc::now();
        RateLimitPolicy {
            id: Uuid::new_v4(),
            name: "test-policy".to_string(),
            requests_per_second: rps,
            burst_size: burst,
            key_by: RateLimitKeyBy::Ip,
            scope,
            created_at: now,
            updated_at: now,
        }
    }

    #[test]
    fn cluster_divided_scales_limits_with_replicas() {
        let policy = sample_policy(10, 4, RateLimitScope::ClusterDivided);
        assert_eq!(GovernorRateLimiter::effective_limits(&policy, 1), (10, 4));
        assert_eq!(GovernorRateLimiter::effective_limits(&policy, 2), (5, 2));
        assert_eq!(GovernorRateLimiter::effective_limits(&policy, 4), (3, 1));

        let per_inst = sample_policy(10, 4, RateLimitScope::PerInstance);
        assert_eq!(GovernorRateLimiter::effective_limits(&per_inst, 4), (10, 4));
    }

    #[test]
    fn governor_enforces_burst_and_returns_retry_after() {
        let limiter = GovernorRateLimiter::new();
        let policy = sample_policy(1, 2, RateLimitScope::PerInstance);

        assert!(matches!(
            limiter.check(&policy, "10.0.0.1", 1),
            RateLimitDecision::Allowed { .. }
        ));
        assert!(matches!(
            limiter.check(&policy, "10.0.0.1", 1),
            RateLimitDecision::Allowed { .. }
        ));
        let third = limiter.check(&policy, "10.0.0.1", 1);
        match third {
            RateLimitDecision::Denied {
                configured_rps,
                effective_rps,
                retry_after_secs,
                ..
            } => {
                assert_eq!(configured_rps, 1);
                assert_eq!(effective_rps, 1);
                assert!(retry_after_secs >= 1);
            }
            other => panic!("expected Denied, got {other:?}"),
        }

        // Separate client key still allowed
        assert!(matches!(
            limiter.check(&policy, "10.0.0.2", 1),
            RateLimitDecision::Allowed { .. }
        ));
    }
}
