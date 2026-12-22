#!/bin/bash
set -e
source "$(dirname "$0")/lib/tls.sh"

# Get script directory
DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"

cleanup() {
    echo "Cleaning up..."
    kill $CONFIG_SERVER_PID 2>/dev/null || true
    kill $MASTER_PID 2>/dev/null || true
    kill $CHUNKSERVER_PID 2>/dev/null || true
    wait $CONFIG_SERVER_PID 2>/dev/null || true
    wait $MASTER_PID 2>/dev/null || true
    wait $CHUNKSERVER_PID 2>/dev/null || true
}
trap cleanup EXIT

CERT_DIR="$CERTS_DIR"

# Kill any existing processes
pkill -f "target/debug/config_server" || true
pkill -f "target/debug/master" || true
pkill -f "target/debug/chunkserver" || true
pkill -f "target/debug/s3-server" || true

# Clean up data
rm -rf /tmp/master_tls
rm -rf /tmp/chunkserver_tls
rm -rf /tmp/config_server_tls
mkdir -p /tmp/master_tls
mkdir -p /tmp/chunkserver_tls

echo "Using certificates from $CERT_DIR"


# Build first so the fixed waits below never include compile time
cargo build --bin config_server --bin master --bin chunkserver --bin dfs_cli

wait_port() { # port
    for _ in $(seq 1 30); do
        nc -z 127.0.0.1 "$1" 2>/dev/null && return 0
        sleep 1
    done
    echo "Error: nothing listening on 127.0.0.1:$1"; exit 1
}

# Start Config Server
echo "Starting Config Server (TLS)..."
RUST_LOG=info ./target/debug/config_server \
    --id 1 \
    --addr 127.0.0.1:50050 \
    --http-port 8080 \
    --raft-url https://127.0.0.1:8080 \
    --storage-dir /tmp/config_server_tls \
    --initial-layout "=shard-0" \
    $(tls_flags config) \
    > config_server.log 2>&1 &
CONFIG_SERVER_PID=$!
echo "Config Server PID: $CONFIG_SERVER_PID"
wait_port 50050

# Start Master
echo "Starting Master (TLS)..."
RUST_LOG=info ./target/debug/master --min-write-replicas 1 \
    --id 1 \
    --addr 127.0.0.1:50051 \
    --http-port 8081 \
    --raft-url https://127.0.0.1:8081 \
    --storage-dir /tmp/master_tls \
    --config-servers 127.0.0.1:50050 \
    --shard-id shard-0 \
    $(tls_flags master) \
    > master.log 2>&1 &
MASTER_PID=$!

echo "Master PID: $MASTER_PID"
wait_port 50051

# Start Chunkserver
echo "Starting Chunkserver (TLS)..."
RUST_LOG=info ./target/debug/chunkserver \
    --addr 127.0.0.1:50052 \
    --http-port 8082 \
    --storage-dir /tmp/chunkserver_tls \
    --config-servers 127.0.0.1:50050 \
    $(tls_flags chunkserver) \
    > chunkserver.log 2>&1 &
CHUNKSERVER_PID=$!

echo "Chunkserver PID: $CHUNKSERVER_PID"
wait_port 50052

# dfs_cli takes the admin certificate from DFS_CA_CERT, DFS_TLS_CERT and DFS_TLS_KEY (lib/tls.sh).
CLI="./target/debug/dfs_cli --master https://127.0.0.1:50051 --config-servers https://127.0.0.1:50050"

# Run CLI over TLS: the master must report itself as Raft leader
echo "Running CLI (TLS)..."
for i in $(seq 1 30); do
    INFO=$($CLI cluster info 2>&1 || true)
    echo "$INFO" | grep -q "Role: Leader" && break
    [ "$i" -eq 30 ] && { echo "$INFO"; echo "FAIL: master did not report Role: Leader over TLS"; exit 1; }
    sleep 1
done
echo "$INFO"
echo "✓ cluster info over TLS: Role: Leader"

# The ChunkServer must have registered with the master over TLS
echo "Checking Safe Mode (Chunkserver status)..."
for i in $(seq 1 30); do
    SAFE=$($CLI safe-mode get 2>&1 || true)
    echo "$SAFE" | grep -qE "ChunkServers: [1-9]" && break
    [ "$i" -eq 30 ] && { echo "$SAFE"; echo "FAIL: no ChunkServer registered over TLS"; exit 1; }
    sleep 1
done
echo "$SAFE"
echo "✓ ChunkServer registered over TLS"

echo "CLI completed."

# Cleanup handled by trap
