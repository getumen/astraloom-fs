#!/bin/bash

# Shard term divergence test.
#
# Each shard's Masters are their own Raft group, so their terms advance
# independently. The ChunkServers fence writes per shard: a write of the
# current leader of one shard must not be refused because another shard's term
# is higher. Before #226 the ChunkServers kept one fence term for all shards,
# and every shard but the one with the highest term got "Stale master term".
#
# This raises shard-2's Raft term well above shard-1's by restarting its
# Master (a single-node Raft group: each restart is a new election), checks
# that the terms really diverge, and then writes and reads a file on each
# shard. Shard-2 is written first, so the ChunkServers learn its higher term
# before shard-1 is written.

set -e
cd "$(dirname "$0")/.."
source test_scripts/lib/tls.sh
source test_scripts/lib/common.sh

RESTARTS=${RESTARTS:-4}
MIN_GAP=3

GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m'
pass() { echo -e "${GREEN}✓ $1${NC}"; }
fail() {
    echo -e "${RED}✗ $1${NC}"
    echo "=== SHARD MAP ==="
    curl -fsS https://localhost:8080/shards | jq . || true
    for c in dfs-chunkserver1-shard1 dfs-chunkserver1-shard2 dfs-chunkserver-extra dfs-chunkserver-extra2; do
        echo "=== $c LOGS ==="
        docker logs "$c" 2>&1 | grep -iE "term|stale|fence" | tail -n 20 || true
    done
    exit 1
}

term_of() { # HTTP port of a Master
    curl -fsS "https://localhost:$1/raft/state" | jq -r .current_term
}

echo "🧪 Shard term divergence test"
echo "============================="

docker compose -f docker-compose.shards.yml up -d --no-build
wait_shards_cluster

# 1. Raise shard-2's term: restart its only Master several times.
for i in $(seq 1 "$RESTARTS"); do
    docker restart dfs-master1-shard2 >/dev/null
    wait_raft_leader 8091
    echo "shard-2 restart $i: term $(term_of 8091)"
done
wait_master_shard_map 8091 2

T1=$(term_of 8081)
T2=$(term_of 8091)
echo "Raft terms: shard-1 $T1, shard-2 $T2"
if [ -z "$T1" ] || [ -z "$T2" ] || [ "$T2" -lt $((T1 + MIN_GAP)) ]; then
    fail "terms did not diverge: shard-1 $T1, shard-2 $T2 (need shard-2 >= shard-1 + $MIN_GAP)"
fi
pass "shard-2's term ($T2) is well above shard-1's ($T1)"

# Let every ChunkServer hear shard-2's new leader (heartbeats every 5 s).
sleep 12

cli() {
    docker exec dfs-master1-shard1 /app/dfs_cli --master localhost:50051 \
        --config-servers config-server:50050 "$@"
}
shard_ls() { # container
    docker exec "$1" /app/dfs_cli --master localhost:50051 ls
}

ID=$(date +%s%N)
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
head -c 200000 /dev/urandom > "$WORK/data.bin"
docker cp "$WORK/data.bin" dfs-master1-shard1:/shard_term_data.bin >/dev/null

# 2. Write and read a file on each shard; shard-2 (higher term) first.
# Ranges: shard-1 ["", "/m"), shard-2 ["/m", end).
for target in "shard-2:/z_term_${ID}.bin:dfs-master1-shard2" "shard-1:/a_term_${ID}.bin:dfs-master1-shard1"; do
    IFS=: read -r shard path container <<< "$target"
    echo "Writing $path ($shard)..."
    if ! out=$(cli put /shard_term_data.bin "$path" 2>&1); then
        echo "$out"
        fail "write to $shard failed"
    fi
    shard_ls "$container" | grep -qF "$path" || fail "$path is not stored by $shard"
    rm -f "$WORK/read.bin"
    if ! out=$(cli get "$path" /shard_term_read.bin 2>&1); then
        echo "$out"
        fail "read from $shard failed"
    fi
    docker cp dfs-master1-shard1:/shard_term_read.bin "$WORK/read.bin" >/dev/null
    cmp -s "$WORK/data.bin" "$WORK/read.bin" || fail "content read from $shard differs"
    pass "write and read on $shard (term $(term_of "$([ "$shard" = shard-1 ] && echo 8081 || echo 8091)"))"
done

# The terms must still differ after the writes, or the check proved nothing.
T1=$(term_of 8081)
T2=$(term_of 8091)
[ "$T2" -ge $((T1 + MIN_GAP)) ] || fail "terms converged during the test: shard-1 $T1, shard-2 $T2"

docker compose -f docker-compose.shards.yml down -v >/dev/null 2>&1
echo -e "${GREEN}🎉 Shard term divergence test passed${NC}"
