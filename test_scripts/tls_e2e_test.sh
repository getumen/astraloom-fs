#!/bin/bash
set -e
source "$(dirname "$0")/lib/tls.sh"

# ============================================================================
# Mutual TLS End-to-End Test (local processes, no Docker)
# A Config Server, a Master and a ChunkServer with their role certificates;
# dfs_cli works over mutual TLS, and every internal port turns away a caller
# without a certificate of the cluster CA, or with one of another CA.
# ============================================================================

CA_CERT="$CERTS_DIR/ca.crt"
OTHER_CA_DIR=$(mktemp -d /tmp/tls_test_other_ca.XXXXXX)

PASS=0
FAIL=0

pass() { echo "  ✅ $1"; PASS=$((PASS+1)); }
fail() { echo "  ❌ $1"; FAIL=$((FAIL+1)); }

cleanup() {
    echo ""
    echo "Cleaning up..."
    kill $CONFIG_SERVER_PID $MASTER_PID $CHUNKSERVER_PID 2>/dev/null || true
    wait $CONFIG_SERVER_PID $MASTER_PID $CHUNKSERVER_PID 2>/dev/null || true
    rm -f /tmp/tls_test_*.log
    rm -rf "$OTHER_CA_DIR"
}
trap cleanup EXIT

# Clean up data dirs
rm -rf /tmp/tls_test_config /tmp/tls_test_master /tmp/tls_test_chunk /tmp/tls_test_download.txt
mkdir -p /tmp/tls_test_config /tmp/tls_test_master /tmp/tls_test_chunk

echo "============================================"
echo " Mutual TLS End-to-End Test"
echo "============================================"
echo ""

# Build all binaries first
echo "Building binaries..."
cargo build --bin config_server --bin master --bin chunkserver --bin dfs_cli
echo ""

wait_port() { # port
    for _ in $(seq 1 30); do
        nc -z 127.0.0.1 "$1" 2>/dev/null && return 0
        sleep 1
    done
    return 1
}

# --- A server refuses to start without its certificate ---
echo "0. A server without --ca-cert/--tls-cert/--tls-key does not start"
if (unset DFS_CA_CERT DFS_TLS_CERT DFS_TLS_KEY
    timeout 10 ./target/debug/config_server --id 1 --addr 127.0.0.1:60050 --http-port 9080 \
        --raft-url https://127.0.0.1:9080 \
        --storage-dir /tmp/tls_test_config > /tmp/tls_test_noflags.log 2>&1); then
    fail "Config Server started without certificates"
else
    pass "Config Server refused to start without certificates"
fi
if timeout 10 ./target/debug/config_server --id 1 --addr 127.0.0.1:60050 --http-port 9080 \
    --raft-url https://127.0.0.1:9080 --storage-dir /tmp/tls_test_config $(tls_flags admin) > /tmp/tls_test_noflags.log 2>&1; then
    fail "Config Server started with an admin certificate"
else
    grep -q "does not grant the role config" /tmp/tls_test_noflags.log &&
        pass "Config Server refused a certificate without its role" ||
        { fail "Config Server failed for another reason"; cat /tmp/tls_test_noflags.log; }
fi

# --- Start Config Server ---
echo "1. Starting Config Server (mTLS)..."
RUST_LOG=info ./target/debug/config_server \
    --id 1 \
    --addr 127.0.0.1:60050 \
    --http-port 9080 \
    --raft-url https://127.0.0.1:9080 \
    --storage-dir /tmp/tls_test_config \
    --initial-layout "=shard-0" \
    $(tls_flags config) \
    > /tmp/tls_test_config.log 2>&1 &
CONFIG_SERVER_PID=$!

if wait_port 60050 && kill -0 $CONFIG_SERVER_PID 2>/dev/null; then
    pass "Config Server started (PID: $CONFIG_SERVER_PID)"
else
    fail "Config Server failed to start"
    cat /tmp/tls_test_config.log
    exit 1
fi

# --- Start Master ---
echo "2. Starting Master (mTLS)..."
RUST_LOG=info ./target/debug/master --min-write-replicas 1 \
    --id 1 \
    --addr 127.0.0.1:60051 \
    --http-port 9081 \
    --raft-url https://127.0.0.1:9081 \
    --advertise-addr 127.0.0.1:60051 \
    --storage-dir /tmp/tls_test_master \
    --config-servers https://127.0.0.1:60050 \
    --shard-id shard-0 \
    $(tls_flags master) \
    > /tmp/tls_test_master.log 2>&1 &
MASTER_PID=$!

if wait_port 60051 && kill -0 $MASTER_PID 2>/dev/null; then
    pass "Master started (PID: $MASTER_PID)"
else
    fail "Master failed to start"
    cat /tmp/tls_test_master.log
    exit 1
fi

# --- Start ChunkServer ---
echo "3. Starting ChunkServer (mTLS)..."
RUST_LOG=info ./target/debug/chunkserver \
    --addr 127.0.0.1:60052 \
    --http-port 9082 \
    --storage-dir /tmp/tls_test_chunk \
    --config-servers 127.0.0.1:60050 \
    $(tls_flags chunkserver) \
    --advertise-addr 127.0.0.1:60052 \
    > /tmp/tls_test_chunk.log 2>&1 &
CHUNKSERVER_PID=$!

if wait_port 60052 && kill -0 $CHUNKSERVER_PID 2>/dev/null; then
    pass "ChunkServer started (PID: $CHUNKSERVER_PID)"
else
    fail "ChunkServer failed to start"
    cat /tmp/tls_test_chunk.log
    exit 1
fi

echo ""
echo "--- CLI over mutual TLS (admin certificate) ---"
echo ""

CLI="./target/debug/dfs_cli --master 127.0.0.1:60051 --config-servers 127.0.0.1:60050"

echo "4. Testing: cluster info"
OUTPUT=""
for _ in $(seq 1 30); do
    OUTPUT=$($CLI cluster info 2>&1 || true)
    echo "$OUTPUT" | grep -q "Role: Leader" && break
    sleep 1
done
if echo "$OUTPUT" | grep -q "Role: Leader"; then
    pass "cluster info returned Leader status"
else
    fail "cluster info didn't show Leader"
    echo "  Output: $OUTPUT"
fi

echo "5. Testing: the ChunkServer registered over mutual TLS"
for _ in $(seq 1 30); do
    OUTPUT=$($CLI safe-mode get 2>&1 || true)
    echo "$OUTPUT" | grep -qE "ChunkServers: [1-9]" && break
    sleep 1
done
if echo "$OUTPUT" | grep -qE "ChunkServers: [1-9]"; then
    pass "safe-mode get shows the ChunkServer"
else
    fail "no ChunkServer registered"
    echo "  Output: $OUTPUT"
fi
$CLI safe-mode leave >/dev/null 2>&1 || true

echo "6. Testing: put and get a file"
echo "Hello TLS World!" > /tmp/tls_test_file.txt
OK=""
for _ in $(seq 1 20); do
    if $CLI put /tmp/tls_test_file.txt /tls_test/hello.txt > /tmp/tls_test_put.log 2>&1; then OK=1; break; fi
    sleep 1
done
if [ -n "$OK" ] && $CLI get /tls_test/hello.txt /tmp/tls_test_download.txt >/dev/null 2>&1 &&
    grep -q "Hello TLS World" /tmp/tls_test_download.txt; then
    pass "File written and read back over mutual TLS"
else
    fail "File put/get failed"
    cat /tmp/tls_test_put.log
fi

echo ""
echo "--- Callers without a certificate of the cluster CA are turned away ---"
echo ""

# A certificate of another CA, with every role name.
openssl req -x509 -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
    -keyout "$OTHER_CA_DIR/ca.key" -out "$OTHER_CA_DIR/ca.crt" -days 1 -subj "/CN=Other CA" 2>/dev/null
openssl req -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
    -keyout "$OTHER_CA_DIR/forged.key" -out "$OTHER_CA_DIR/forged.csr" -subj "/CN=forged" 2>/dev/null
printf 'extendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=DNS:master.dfs.internal,DNS:admin.dfs.internal,DNS:chunkserver.dfs.internal\n' \
    > "$OTHER_CA_DIR/ext"
openssl x509 -req -in "$OTHER_CA_DIR/forged.csr" -CA "$OTHER_CA_DIR/ca.crt" -CAkey "$OTHER_CA_DIR/ca.key" \
    -CAcreateserial -out "$OTHER_CA_DIR/forged.crt" -days 1 -extfile "$OTHER_CA_DIR/ext" 2>/dev/null

# An empty gRPC request to a gRPC port; prints the HTTP status.
grpc_call() { # port path [curl args]
    local port=$1 path=$2; shift 2
    printf '\0\0\0\0\0' | curl -sS --http2 --cacert "$CA_CERT" -o /dev/null -w '%{http_code}' \
        -H 'content-type: application/grpc' -H 'te: trailers' --data-binary @- \
        "https://localhost:$port$path" "$@"
}

for target in "60051 /dfs.MasterService/GetSafeModeStatus Master" \
              "60050 /dfs.ConfigService/FetchShardMap ConfigService" \
              "60052 /dfs.ChunkServerService/ReadBlock ChunkServer"; do
    set -- $target
    if code=$(grpc_call "$1" "$2" 2>/dev/null); then
        fail "$3 gRPC answered a caller without a certificate (HTTP $code)"
    else
        pass "$3 gRPC rejected a caller without a certificate"
    fi
    if code=$(grpc_call "$1" "$2" --cert "$OTHER_CA_DIR/forged.crt" --key "$OTHER_CA_DIR/forged.key" 2>/dev/null); then
        fail "$3 gRPC answered a certificate of another CA (HTTP $code)"
    else
        pass "$3 gRPC rejected a certificate of another CA"
    fi
    code=$(grpc_call "$1" "$2" --cert "$CERTS_DIR/admin.crt" --key "$CERTS_DIR/admin.key" 2>/dev/null || true)
    [ "$code" = 200 ] && pass "$3 gRPC answered the admin certificate" ||
        fail "$3 gRPC did not answer the admin certificate (HTTP $code)"
done

# A role the method does not allow: Heartbeat is for ChunkServers.
headers=$(printf '\0\0\0\0\0' | curl -sS --http2 --cacert "$CA_CERT" -o /dev/null -D - \
    -H 'content-type: application/grpc' -H 'te: trailers' --data-binary @- \
    --cert "$CERTS_DIR/admin.crt" --key "$CERTS_DIR/admin.key" \
    https://localhost:60051/dfs.MasterService/Heartbeat 2>/dev/null || true)
echo "$headers" | grep -qi "grpc-status: 7" && pass "Master Heartbeat refused to the admin role (PERMISSION_DENIED)" ||
    { fail "Master Heartbeat was not refused to the admin role"; echo "$headers"; }

raft_append() { # port [curl args]
    local port=$1; shift
    curl -sS -o /dev/null -w '%{http_code}' -X POST -H 'content-type: application/json' -d '{}' \
        "https://localhost:$port/raft/append" "$@"
}
code=$(raft_append 9081 2>/dev/null || true)
[ "$code" = 401 ] && pass "Master /raft/append without a certificate: 401" ||
    fail "Master /raft/append without a certificate: HTTP $code"
if code=$(raft_append 9081 --cert "$OTHER_CA_DIR/forged.crt" --key "$OTHER_CA_DIR/forged.key" 2>/dev/null); then
    fail "Master /raft/append answered a certificate of another CA (HTTP $code)"
else
    pass "Master /raft/append rejected a certificate of another CA"
fi
code=$(raft_append 9081 --cert "$CERTS_DIR/admin.crt" --key "$CERTS_DIR/admin.key" 2>/dev/null || true)
[ "$code" = 403 ] && pass "Master /raft/append with the admin certificate: 403" ||
    fail "Master /raft/append with the admin certificate: HTTP $code"
code=$(raft_append 9080 --cert "$CERTS_DIR/master.crt" --key "$CERTS_DIR/master.key" 2>/dev/null || true)
[ "$code" = 403 ] && pass "Config Server /raft/append with a Master certificate: 403" ||
    fail "Config Server /raft/append with a Master certificate: HTTP $code"
# The guard admits a Master; the empty body is then malformed.
code=$(raft_append 9081 --cert "$CERTS_DIR/master.crt" --key "$CERTS_DIR/master.key" 2>/dev/null || true)
case $code in 400|415|422) pass "Master /raft/append admits a Master certificate (HTTP $code for an empty body)" ;;
    *) fail "Master /raft/append with a Master certificate: HTTP $code" ;; esac
if curl -sS -o /dev/null -X POST -d '{}' http://localhost:9081/raft/append 2>/dev/null; then
    fail "Master answered plaintext HTTP"
else
    pass "Master does not answer plaintext HTTP"
fi
code=$(curl -sS -o /dev/null -w '%{http_code}' https://localhost:9081/health 2>/dev/null || true)
[ "$code" = 200 ] && pass "Master /health is open over TLS without a certificate" ||
    fail "Master /health: HTTP $code"

echo ""
echo "============================================"
echo " Results: $PASS passed, $FAIL failed"
echo "============================================"

if [ $FAIL -gt 0 ]; then
    echo ""
    echo "--- Config Server Log (last 10 lines) ---"
    tail -10 /tmp/tls_test_config.log 2>/dev/null || true
    echo "--- Master Log (last 10 lines) ---"
    tail -10 /tmp/tls_test_master.log 2>/dev/null || true
    echo "--- ChunkServer Log (last 10 lines) ---"
    tail -10 /tmp/tls_test_chunk.log 2>/dev/null || true
    exit 1
fi
