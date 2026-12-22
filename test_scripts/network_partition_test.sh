#!/bin/bash
# Real network partition testing using Toxiproxy.
#
# Topology (docker-compose.toxiproxy-sharded.yml): every DFS service advertises and is
# dialed through a Toxiproxy proxy, so toxics on a proxy really cut that service off:
#   config-server        toxiproxy:60150 -> dfs-config-server:50050
#   master1-shard1       toxiproxy:60151 -> dfs-master1-shard1:50051   (owns paths >= /m)
#   master1-shard2       toxiproxy:60161 -> dfs-master1-shard2:50051   (owns paths <  /m)
#   chunkserver1-shard1  toxiproxy:60152 -> dfs-chunkserver1-shard1:50052
#
# Every assertion is a gRPC call made from inside the cluster network THROUGH the
# proxies, so it observes the injected fault (and must observe it to pass).

set -e
source "$(dirname "$0")/lib/tls.sh"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

COMPOSE_FILE="docker-compose.toxiproxy-sharded.yml"
TOXIPROXY_API="http://localhost:8474"
CLIENT_CONTAINER="dfs-chunkserver-extra"

RED='\033[0;31m'
GREEN='\033[0;32m'
CYAN='\033[0;36m'
NC='\033[0m'

PASSED=0
FAILED=0

log_info()  { echo -e "${GREEN}[INFO]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }
log_test()  { echo -e "${CYAN}[TEST]${NC} $1"; }
pass() { log_info "PASS: $1"; PASSED=$((PASSED + 1)); }
fail() { log_error "FAIL: $1"; FAILED=$((FAILED + 1)); }

# ---------------------------------------------------------------------------
# Toxiproxy (HTTP API; errors abort the test so faults are never silently skipped)
# ---------------------------------------------------------------------------
create_proxy() { # name listen-port upstream
    curl -fsS -X POST "$TOXIPROXY_API/proxies" \
        -d "{\"name\":\"$1\",\"listen\":\"0.0.0.0:$2\",\"upstream\":\"$3\",\"enabled\":true}" >/dev/null
}
toxic_add() { # proxy toxic-name type attributes-json
    curl -fsS -X POST "$TOXIPROXY_API/proxies/$1/toxics" \
        -d "{\"name\":\"$2\",\"type\":\"$3\",\"stream\":\"downstream\",\"attributes\":$4}" >/dev/null
}
toxic_remove() { # proxy toxic-name
    curl -fsS -X DELETE "$TOXIPROXY_API/proxies/$1/toxics/$2" >/dev/null
}

cleanup() {
    log_info "Stopping cluster..."
    docker compose -f "$COMPOSE_FILE" down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

# ---------------------------------------------------------------------------
# gRPC probes (run inside the cluster network, through the proxies)
# ---------------------------------------------------------------------------
dfs() { # args... ; bounded so a black-holed connection cannot hang the test
    docker exec "$CLIENT_CONTAINER" timeout 15 /app/dfs_cli --max-retries 1 --initial-backoff-ms 100 "$@"
}
# Succeeds iff the master behind proxy port $1 answers a Raft cluster-info RPC.
master_reachable() {
    dfs --master "toxiproxy:$1" cluster info 2>/dev/null | grep -q "Role:"
}
# Elapsed milliseconds of a successful cluster-info RPC through proxy port $1 (fails if the RPC fails).
master_rtt_ms() {
    local start end
    start=$(date +%s%N)
    master_reachable "$1" || return 1
    end=$(date +%s%N)
    echo $(((end - start) / 1000000))
}
MASTERS="toxiproxy:60151,toxiproxy:60161"
read_back() { # dfs-path expected-content
    local out
    dfs --master "$MASTERS" get "$1" /tmp/np_readback.txt >/dev/null 2>&1 || return 1
    out=$(docker exec "$CLIENT_CONTAINER" cat /tmp/np_readback.txt)
    [ "$out" = "$2" ]
}
write_file() { # dfs-path content
    docker exec "$CLIENT_CONTAINER" sh -c "printf '%s' '$2' > /tmp/np_write.txt"
    local out
    out=$(dfs --master "$MASTERS" put /tmp/np_write.txt "$1" 2>&1) || {
        echo "put $1 failed: $out" | grep -v "^\s*$" | tail -25 >&2
        return 1
    }
}

# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------
setup_cluster() {
    log_info "Starting Toxiproxy..."
    docker compose -f "$COMPOSE_FILE" down -v >/dev/null 2>&1 || true
    docker compose -f "$COMPOSE_FILE" up -d --no-build toxiproxy
    for i in $(seq 1 30); do
        curl -fsS "$TOXIPROXY_API/version" >/dev/null 2>&1 && break
        [ "$i" -eq 30 ] && { log_error "Toxiproxy API not reachable"; exit 1; }
        sleep 1
    done
    create_proxy config-server       60150 dfs-config-server:50050
    create_proxy master1-shard1      60151 dfs-master1-shard1:50051
    create_proxy master1-shard2      60161 dfs-master1-shard2:50051
    create_proxy chunkserver1-shard1 60152 dfs-chunkserver1-shard1:50052
    log_info "Proxies created"

    log_info "Starting DFS services..."
    docker compose -f "$COMPOSE_FILE" up -d --no-build
    for i in $(seq 1 60); do
        n=$(curl -fsS https://localhost:8080/shards 2>/dev/null | jq '.shards | length' 2>/dev/null || echo 0)
        [ "$n" -ge 2 ] && break
        [ "$i" -eq 60 ] && { log_error "Shards did not register (got $n)"; exit 1; }
        sleep 1
    done
    for port in 60151 60161; do
        for i in $(seq 1 30); do
            master_reachable "$port" && break
            [ "$i" -eq 30 ] && { log_error "Master behind toxiproxy:$port not reachable"; exit 1; }
            sleep 1
        done
    done
    sleep 5 # let ChunkServers heartbeat in

    # Seed one file per shard for the read checks below.
    write_file /z_np_seed.txt "seed-shard1" || { log_error "Seeding shard1 failed"; exit 1; }
    write_file /a_np_seed.txt "seed-shard2" || { log_error "Seeding shard2 failed"; exit 1; }
    read_back /z_np_seed.txt "seed-shard1" || { log_error "Seed read-back (shard1) failed"; exit 1; }
    read_back /a_np_seed.txt "seed-shard2" || { log_error "Seed read-back (shard2) failed"; exit 1; }
    log_info "Cluster ready; seed files written on both shards"
}

# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

# Test 1: isolating shard1's master must cut it off, leave shard2 working, and heal.
test_shard_isolation() {
    log_test "Test 1: Shard isolation (timeout toxic on master1-shard1)"
    toxic_add master1-shard1 isolate timeout '{"timeout":0}'
    sleep 2

    if master_reachable 60151; then
        fail "master1-shard1 still reachable through an isolated proxy (fault not applied)"
    else
        pass "master1-shard1 unreachable while isolated"
    fi
    if read_back /a_np_seed.txt "seed-shard2"; then
        pass "shard2 data readable while shard1 is isolated"
    else
        fail "shard2 data unreadable while only shard1 is isolated"
    fi

    toxic_remove master1-shard1 isolate
    sleep 2
    if master_reachable 60151 && read_back /z_np_seed.txt "seed-shard1"; then
        pass "shard1 reachable and its data readable after healing"
    else
        fail "shard1 did not recover after healing"
    fi

    # Cut off for longer than 15 seconds, the Master took every ChunkServer for
    # dead. It takes writes again once two of them have reported.
    local recovered=""
    for i in $(seq 1 30); do
        if write_file "/z_np_healed$i.txt" "healed" 2>/dev/null; then
            recovered=$i
            break
        fi
        sleep 1
    done
    if [ -n "$recovered" ] && read_back "/z_np_healed$recovered.txt" "healed"; then
        pass "shard1 takes writes again after healing (attempt $recovered)"
    else
        fail "shard1 took no writes within 30 attempts after healing"
    fi
}

# Test 2: latency on shard1's master must slow its RPCs but not break them.
test_high_latency() {
    log_test "Test 2: High latency (500ms on master1-shard1)"
    local base slow
    base=$(master_rtt_ms 60151) || { fail "baseline RPC to shard1 failed"; return; }
    toxic_add master1-shard1 slow latency '{"latency":500,"jitter":50}'
    if slow=$(master_rtt_ms 60151); then
        log_info "cluster-info RTT: baseline ${base}ms, with latency ${slow}ms"
        if [ "$slow" -ge 400 ]; then
            pass "shard1 RPC succeeded and observed the injected latency"
        else
            fail "RPC did not observe the latency toxic (${slow}ms)"
        fi
    else
        fail "shard1 RPC failed under 500ms latency"
    fi
    toxic_remove master1-shard1 slow
}

# Test 3: with the Config Server cut off, both shards keep serving reads and writes.
test_config_server_isolation() {
    log_test "Test 3: Config Server isolation"
    toxic_add config-server isolate timeout '{"timeout":0}'
    sleep 3

    if write_file /z_np_cfg.txt "cfg-shard1" && read_back /z_np_cfg.txt "cfg-shard1"; then
        pass "shard1 serves writes/reads without the Config Server"
    else
        fail "shard1 write/read failed without the Config Server"
    fi
    if write_file /a_np_cfg.txt "cfg-shard2" && read_back /a_np_cfg.txt "cfg-shard2"; then
        pass "shard2 serves writes/reads without the Config Server"
    else
        fail "shard2 write/read failed without the Config Server"
    fi

    toxic_remove config-server isolate
    sleep 2
}

# Test 4: with one ChunkServer cut off, existing data stays readable
# (4 ChunkServers, replication factor 3).
test_chunkserver_disconnection() {
    log_test "Test 4: ChunkServer disconnection (chunkserver1-shard1)"
    toxic_add chunkserver1-shard1 isolate timeout '{"timeout":0}'
    sleep 2

    if read_back /z_np_seed.txt "seed-shard1" && read_back /a_np_seed.txt "seed-shard2"; then
        pass "existing data readable with one ChunkServer partitioned"
    else
        fail "data unreadable with one ChunkServer partitioned"
    fi

    toxic_remove chunkserver1-shard1 isolate
    sleep 2
}

# Test 5: a bandwidth-starved shard2 must not affect shard1.
test_bandwidth_limit() {
    log_test "Test 5: Bandwidth limit (1KB/s on master1-shard2)"
    toxic_add master1-shard2 starve bandwidth '{"rate":1}'
    sleep 2

    local rtt
    if rtt=$(master_rtt_ms 60151) && [ "$rtt" -lt 2000 ]; then
        pass "shard1 unaffected by shard2 bandwidth limit (${rtt}ms)"
    else
        fail "shard1 affected by shard2 bandwidth limit"
    fi
    if read_back /z_np_seed.txt "seed-shard1"; then
        pass "shard1 data readable while shard2 is bandwidth-limited"
    else
        fail "shard1 data unreadable while shard2 is bandwidth-limited"
    fi

    toxic_remove master1-shard2 starve
    sleep 2
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
setup_cluster

test_shard_isolation
test_high_latency
test_config_server_isolation
test_chunkserver_disconnection
test_bandwidth_limit

log_test "Results: ${PASSED} passed, ${FAILED} failed"
if [ "$FAILED" -gt 0 ]; then
    log_error "Some tests failed!"
    exit 1
fi
log_info "All tests passed!"
