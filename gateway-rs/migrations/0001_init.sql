-- Initial PostgreSQL schema for API Gateway Control Plane

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS upstreams (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(128) NOT NULL UNIQUE,
    lb_strategy VARCHAR(32) NOT NULL DEFAULT 'adaptive_ewma'
        CHECK (lb_strategy IN ('weighted_round_robin', 'least_connections', 'adaptive_ewma')),
    health_check_path VARCHAR(255) NOT NULL DEFAULT '/health',
    health_check_interval_ms INT NOT NULL DEFAULT 5000 CHECK (health_check_interval_ms >= 200),
    health_check_timeout_ms INT NOT NULL DEFAULT 2000 CHECK (health_check_timeout_ms >= 100),
    unhealthy_threshold INT NOT NULL DEFAULT 2 CHECK (unhealthy_threshold >= 1),
    healthy_threshold INT NOT NULL DEFAULT 2 CHECK (healthy_threshold >= 1),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS upstream_nodes (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    upstream_id UUID NOT NULL REFERENCES upstreams(id) ON DELETE CASCADE,
    address VARCHAR(255) NOT NULL,
    weight INT NOT NULL DEFAULT 1 CHECK (weight >= 1 AND weight <= 1000),
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (upstream_id, address)
);

CREATE TABLE IF NOT EXISTS rate_limit_policies (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(128) NOT NULL UNIQUE,
    requests_per_second INT NOT NULL CHECK (requests_per_second >= 1),
    burst_size INT NOT NULL CHECK (burst_size >= 1),
    key_by VARCHAR(32) NOT NULL DEFAULT 'ip'
        CHECK (key_by IN ('ip', 'api_key', 'global')),
    scope VARCHAR(32) NOT NULL DEFAULT 'cluster_divided'
        CHECK (scope IN ('per_instance', 'cluster_divided')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS routes (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(128) NOT NULL UNIQUE,
    path_prefix VARCHAR(255) NOT NULL,
    strip_prefix BOOLEAN NOT NULL DEFAULT FALSE,
    upstream_id UUID NOT NULL REFERENCES upstreams(id) ON DELETE RESTRICT,
    rate_limit_policy_id UUID REFERENCES rate_limit_policies(id) ON DELETE SET NULL,
    require_api_key BOOLEAN NOT NULL DEFAULT FALSE,
    timeout_ms INT NOT NULL DEFAULT 10000 CHECK (timeout_ms >= 100),
    priority INT NOT NULL DEFAULT 0,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS api_keys (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    key_prefix VARCHAR(16) NOT NULL,
    key_hash VARCHAR(128) NOT NULL UNIQUE,
    client_name VARCHAR(128) NOT NULL,
    rate_limit_policy_id UUID REFERENCES rate_limit_policies(id) ON DELETE SET NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS gateway_instances (
    instance_id VARCHAR(128) PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_heartbeat TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_upstream_nodes_upstream_id ON upstream_nodes(upstream_id);
CREATE INDEX IF NOT EXISTS idx_routes_upstream_id ON routes(upstream_id);
CREATE INDEX IF NOT EXISTS idx_routes_enabled_priority ON routes(enabled, priority DESC);
CREATE INDEX IF NOT EXISTS idx_api_keys_rate_limit_policy_id ON api_keys(rate_limit_policy_id);
CREATE INDEX IF NOT EXISTS idx_routes_rate_limit_policy_id ON routes(rate_limit_policy_id);
