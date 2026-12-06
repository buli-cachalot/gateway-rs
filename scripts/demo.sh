#!/usr/bin/env bash
set -euo pipefail

GW1_DATA="${GW1_DATA:-http://127.0.0.1:8080}"
GW1_ADMIN="${GW1_ADMIN:-http://127.0.0.1:8081}"
GW2_DATA="${GW2_DATA:-http://127.0.0.1:8082}"
GW2_ADMIN="${GW2_ADMIN:-http://127.0.0.1:8083}"
MOCK1_URL="${MOCK1_URL:-http://127.0.0.1:9001}"
MOCK2_URL="${MOCK2_URL:-http://127.0.0.1:9002}"
MOCK3_URL="${MOCK3_URL:-http://127.0.0.1:9003}"

TEMP_ROUTE_ID=""

cleanup() {
    curl -fsS -X POST "${MOCK2_URL}/admin/delay?ms=0" >/dev/null 2>&1 || true
    curl -fsS -X POST "${MOCK1_URL}/admin/fail?enabled=false" >/dev/null 2>&1 || true
    if [ -n "${TEMP_ROUTE_ID}" ]; then
        curl -fsS -X DELETE "${GW1_ADMIN}/admin/routes/${TEMP_ROUTE_ID}" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

echo "=== 1. Health, Ready & Cluster Snapshot ==="
curl -fsS "${GW1_ADMIN}/health" && echo
curl -fsS "${GW1_ADMIN}/ready" && echo
curl -fsS "${GW2_ADMIN}/ready" && echo

ACTIVE_REPLICAS=$(curl -fsS "${GW1_ADMIN}/admin/snapshot" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['active_replicas'])")
UPSTREAM_ID=$(curl -fsS "${GW1_ADMIN}/admin/upstreams" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d[0]['upstream']['id'])")
echo "Active replicas observed via PostgreSQL heartbeat: ${ACTIVE_REPLICAS}"
if [ "${ACTIVE_REPLICAS}" -lt 2 ]; then
    echo "ERROR: expected at least 2 active replicas, got ${ACTIVE_REPLICAS}" >&2
    exit 1
fi

echo
echo "=== 2. Hot-Reload Sync via PostgreSQL LISTEN/NOTIFY ==="
CREATE_RESP=$(curl -fsS -X POST "${GW1_ADMIN}/admin/routes" \
    -H "Content-Type: application/json" \
    -d "{\"name\":\"live-demo-route\",\"path_prefix\":\"/api/v1/live\",\"strip_prefix\":true,\"upstream_id\":\"${UPSTREAM_ID}\",\"require_api_key\":false,\"priority\":50}")
TEMP_ROUTE_ID=$(echo "${CREATE_RESP}" | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")
sleep 0.4
LIVE_CODE=$(curl -s -o /dev/null -w "%{http_code}" "${GW2_DATA}/api/v1/live/ping")
echo "Created route on gateway-1 (${TEMP_ROUTE_ID}), gateway-2 returned HTTP ${LIVE_CODE} for /api/v1/live/ping"
if [ "${LIVE_CODE}" != "200" ]; then
    echo "ERROR: expected 200 from gateway-2 after LISTEN/NOTIFY sync" >&2
    exit 1
fi
curl -fsS -X DELETE "${GW1_ADMIN}/admin/routes/${TEMP_ROUTE_ID}" >/dev/null
TEMP_ROUTE_ID=""
sleep 0.3

echo
echo "=== 3. API Key Authentication & VIP Rate-Limit Policy ==="
UNAUTH_CODE=$(curl -s -o /dev/null -w "%{http_code}" "${GW1_DATA}/api/v1/protected/orders")
echo "Without X-API-Key -> HTTP ${UNAUTH_CODE}"
if [ "${UNAUTH_CODE}" != "401" ]; then
    echo "ERROR: expected 401 without API key" >&2
    exit 1
fi
AUTH_HEADERS=$(curl -fsS -D - -o /dev/null -H "X-API-Key: demo-secret-key-123" "${GW1_DATA}/api/v1/protected/orders" | tr -d '\r')
echo "${AUTH_HEADERS}" | grep -iE "^(HTTP/|x-ratelimit-|x-gateway-instance|x-upstream-node)"

echo
echo "=== 4. Rate Limiting Burst Test (governor GCRA) ==="
OK_COUNT=0
RL_COUNT=0
for _ in $(seq 1 40); do
    CODE=$(curl -s -o /dev/null -w "%{http_code}" "${GW1_DATA}/api/v1/demo/burst")
    if [ "${CODE}" = "200" ]; then
        OK_COUNT=$((OK_COUNT + 1))
    elif [ "${CODE}" = "429" ]; then
        RL_COUNT=$((RL_COUNT + 1))
    fi
done
echo "Burst of 40 requests -> 200 OK: ${OK_COUNT}, 429 Too Many Requests: ${RL_COUNT}"
if [ "${RL_COUNT}" -eq 0 ]; then
    echo "ERROR: expected at least some 429 responses during burst" >&2
    exit 1
fi
sleep 2.5

echo
echo "=== 5. Dynamic Adaptive EWMA Load Balancing (mock-2 delay = 250ms) ==="
curl -fsS -X POST "${MOCK2_URL}/admin/delay?ms=250" >/dev/null
DIST=$(python3 - "${GW1_DATA}/api/v1/demo/ewma" <<'PY'
import sys, urllib.request
from collections import Counter
url = sys.argv[1]
counts = Counter()
for _ in range(30):
    req = urllib.request.Request(url, headers={"X-API-Key": "demo-secret-key-123"})
    with urllib.request.urlopen(req, timeout=5) as resp:
        counts[resp.headers.get("X-Upstream-Node", "unknown")] += 1
for node, cnt in sorted(counts.items()):
    print(f"  {node}: {cnt}")
PY
)
echo "${DIST}"
curl -fsS -X POST "${MOCK2_URL}/admin/delay?ms=0" >/dev/null

echo
echo "=== 6. Active Health-Check Failover (mock-1 disabled) ==="
curl -fsS -X POST "${MOCK1_URL}/admin/fail?enabled=true" >/dev/null
echo "Waiting 7s for active health checker (interval=3s, threshold=2)..."
sleep 7
FAILOVER_OUT=$(python3 - "${GW1_DATA}/api/v1/demo/failover" <<'PY'
import sys, urllib.request
from collections import Counter
url = sys.argv[1]
counts = Counter()
for _ in range(15):
    req = urllib.request.Request(url, headers={"X-API-Key": "demo-secret-key-123"})
    with urllib.request.urlopen(req, timeout=5) as resp:
        assert resp.status == 200
        counts[resp.headers.get("X-Upstream-Node", "unknown")] += 1
for node, cnt in sorted(counts.items()):
    print(f"  {node}: {cnt}")
if any("mock-1" in k for k in counts):
    raise SystemExit("ERROR: mock-1 received traffic while unhealthy!")
PY
)
echo "${FAILOVER_OUT}"
curl -fsS -X POST "${MOCK1_URL}/admin/fail?enabled=false" >/dev/null

echo
echo "ALL 6 DEMO SCENARIOS PASSED SUCCESSFULLY!"
