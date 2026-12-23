# Shared helpers for the shell integration tests (default docker-compose.yml cluster).
# Source from a test script:  source "$(dirname "$0")/lib/common.sh"
# Every wait_* helper fails the test (exit 1) on timeout instead of "proceeding anyway".

# Wait until the master behind HTTP port $1 (8081 = shard1, 8091 = shard2) reports Raft role Leader.
wait_raft_leader() {
    local port=$1 tries=${2:-60} i
    for i in $(seq 1 "$tries"); do
        if curl -fsS "https://localhost:${port}/raft/state" 2>/dev/null | grep -q '"role":"Leader"'; then
            return 0
        fi
        sleep 1
    done
    echo "Error: no Raft leader on localhost:${port} after ${tries}s" >&2
    exit 1
}

# Wait until the Masters have a leader and the ChunkServers have reported.
wait_default_cluster() {
    local i port state
    for i in $(seq 1 90); do
        for port in 8081 8091 8101; do
            state=$(curl -fsS -m 2 "https://localhost:$port/raft/state" 2>/dev/null) || continue
            if [[ "$state" == *'"leads":true'* ]]; then
                sleep 6 # a heartbeat comes every 5 seconds
                return 0
            fi
        done
        sleep 1
    done
    echo "Error: no Master leads after 90s" >&2
    exit 1
}

# With docker-compose.shards.yml: wait until both shards are registered in the
# Config Server and both shard masters lead.
wait_shards_cluster() {
    local i n
    for i in $(seq 1 60); do
        n=$(curl -fsS https://localhost:8080/shards 2>/dev/null | jq '.shards | length' 2>/dev/null || echo 0)
        [ "$n" -ge 2 ] && break
        if [ "$i" -eq 60 ]; then
            echo "Error: expected 2 shards in the Config Server, got $n" >&2
            exit 1
        fi
        sleep 1
    done
    wait_raft_leader 8081
    wait_raft_leader 8091
    wait_master_shard_map 8081 2
    wait_master_shard_map 8091 2
}

# Wait until the Master whose HTTP API is on localhost:$1 knows at least $2
# shards and has loaded the ranges it owns (until then it answers every
# request with a retryable error).
wait_master_shard_map() {
    local port=$1 want=$2 i n owned
    for i in $(seq 1 30); do
        n=$(curl -fsS "https://localhost:$port/shards" 2>/dev/null | jq '.shards | length' 2>/dev/null || echo 0)
        owned=$(curl -fsS "https://localhost:$port/shards" 2>/dev/null | jq -c '.self.owned' 2>/dev/null || echo null)
        [ "$n" -ge "$want" ] && [ "$owned" != "null" ] && return 0
        sleep 1
    done
    echo "Error: Master on port $port knows $n shards (expected $want), owned ranges: $owned" >&2
    exit 1
}

# Wait until the S3 gateway at $1 (default http://localhost:9000) answers /health with 200.
wait_s3_ready() {
    local endpoint=${1:-http://localhost:9000} i
    for i in $(seq 1 60); do
        if [ "$(curl -s -o /dev/null -w '%{http_code}' "$endpoint/health" 2>/dev/null)" = "200" ]; then
            return 0
        fi
        sleep 1
    done
    echo "Error: S3 server at $endpoint not ready after 60s" >&2
    exit 1
}

# Kill whatever listens on TCP port $1 (stale processes from an aborted run).
# ssh/limactl are skipped so Lima's Docker socket forwarding is never broken.
free_port() {
    local pid comm
    for pid in $(ss -Htlnp "sport = :$1" 2>/dev/null | grep -o 'pid=[0-9]*' | cut -d= -f2 | sort -u); do
        comm=$(ps -p "$pid" -o comm= 2>/dev/null || true)
        if [ "$comm" != "ssh" ] && [ "$comm" != "limactl" ]; then
            kill -9 "$pid" 2>/dev/null || true
        fi
    done
}

# Every internal port requires a client certificate of the cluster CA
# (source lib/tls.sh first). $1: a Master container, gRPC on port 50051 inside
# it; $2: its HTTP port on the host. Each refusal is checked against a control
# call that is admitted, so that a port that is merely down does not pass.
assert_internal_ports_need_mtls() {
    local container=$1 http_port=$2 code
    local grpc=(curl -sS --http2 --cacert /certs/ca.crt -o /dev/null -w '%{http_code}'
        -H 'content-type: application/grpc' -H 'te: trailers' --data-binary @-
        https://localhost:50051/dfs.MasterService/GetSafeModeStatus)
    if code=$(printf '\0\0\0\0\0' | docker exec -i "$container" "${grpc[@]}" 2>/dev/null); then
        echo "Error: $container gRPC answered a caller without a client certificate (HTTP $code)" >&2
        exit 1
    fi
    code=$(printf '\0\0\0\0\0' | docker exec -i "$container" "${grpc[@]}" \
        --cert /certs/admin.crt --key /certs/admin.key 2>/dev/null || true)
    if [ "$code" != 200 ]; then
        echo "Error: $container gRPC did not answer the admin certificate (HTTP $code)" >&2
        exit 1
    fi

    local raft=(curl -sS -o /dev/null -w '%{http_code}' -X POST -H 'content-type: application/json'
        -d '{}' "https://localhost:$http_port/raft/append")
    code=$("${raft[@]}" 2>/dev/null || true)
    if [ "$code" != 401 ]; then
        echo "Error: /raft/append on port $http_port without a client certificate: HTTP $code (expected 401)" >&2
        exit 1
    fi
    code=$("${raft[@]}" --cert "$CERTS_DIR/admin.crt" --key "$CERTS_DIR/admin.key" 2>/dev/null || true)
    if [ "$code" != 403 ]; then
        echo "Error: /raft/append on port $http_port with the admin certificate: HTTP $code (expected 403)" >&2
        exit 1
    fi
    # A Master certificate passes; the empty body is then malformed.
    code=$("${raft[@]}" --cert "$CERTS_DIR/master.crt" --key "$CERTS_DIR/master.key" 2>/dev/null || true)
    case $code in
        400|415|422) ;;
        *) echo "Error: /raft/append on port $http_port with a Master certificate: HTTP $code" >&2; exit 1 ;;
    esac
    if curl -sS -o /dev/null -X POST -d '{}' "http://localhost:$http_port/raft/append" 2>/dev/null; then
        echo "Error: port $http_port answered plaintext HTTP" >&2
        exit 1
    fi
}
