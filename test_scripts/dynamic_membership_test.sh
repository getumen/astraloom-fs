#!/bin/bash
# ============================================================================
# Dynamic Raft membership test (local processes, no Docker)
#
# Starts a 3-node Master Raft group and changes its membership at runtime
# through the AddRaftServer / RemoveRaftServer RPCs (dfs_cli cluster ...):
#   1. add a 4th server: catch-up as non-voting member, then C-old,new -> C-new
#   2. invalid changes are rejected (duplicate add, unknown server)
#   3. remove a follower
#   4. remove the leader: it steps down and the rest elect a new leader
# Every step asserts the committed configuration reported by /raft/state.
# ============================================================================
set -euo pipefail
source "$(dirname "$0")/lib/tls.sh"

cd "$(dirname "$0")/.."

HTTP_BASE=18080   # Raft HTTP port of node N: HTTP_BASE + N
GRPC_BASE=15050   # gRPC port of node N:      GRPC_BASE + N
TEST_DIR=$(mktemp -d /tmp/dynamic_membership_test.XXXXXX)
MASTER=./target/release/master
CLI=./target/release/dfs_cli
declare -A PIDS

cleanup() {
    for pid in "${PIDS[@]}"; do kill "$pid" 2>/dev/null || true; done
    wait 2>/dev/null || true
    rm -rf "$TEST_DIR"
}
trap cleanup EXIT

# Reports on stderr: it is also called inside $(...) captures.
fail() {
    {
        echo "❌ FAIL: $*"
        for n in "${!PIDS[@]}"; do
            echo "--- node $n log (tail) ---"
            tail -20 "$TEST_DIR/node$n.log" || true
        done
    } >&2
    exit 1
}

http_url() { echo "https://127.0.0.1:$((HTTP_BASE + $1))"; }
state() { curl -fsS --max-time 2 "$(http_url "$1")/raft/state"; }

# A node's configuration as "<Simple|Joint> <version> <sorted member ids>",
# with " (uncommitted)" until the node's commit index reaches its entry: a
# node takes a configuration as soon as it stores the entry.
config_of() {
    state "$1" | jq -r '(.cluster_config
        | if .Simple then "Simple \(.Simple.version) \(.Simple.members | keys | map(tonumber) | sort | join(","))"
          else "Joint \(.Joint.version) -" end)
        + (if .commit_index < .config_index then " (uncommitted)" else "" end)'
}

start_node() { # id peer-ids... (no peers: start to join a running cluster)
    local id=$1; shift
    local peers=""
    for p in "$@"; do peers="${peers:+$peers,}$p=$(http_url "$p")"; done
    local membership=(--peers "$peers" --raft-url "$(http_url "$id")")
    [ $# -eq 0 ] && membership=(--join)
    for port in $((HTTP_BASE + id)) $((GRPC_BASE + id)); do
        if ss -Htln "sport = :$port" | grep -q .; then fail "port $port already in use"; fi
    done
    "$MASTER" --id "$id" \
        --addr "127.0.0.1:$((GRPC_BASE + id))" \
        --http-port $((HTTP_BASE + id)) \
        --advertise-addr "127.0.0.1:$((GRPC_BASE + id))" \
        "${membership[@]}" \
        --storage-dir "$TEST_DIR/node$id" \
        --shard-id test-shard \
        $(tls_flags master) \
        > "$TEST_DIR/node$id.log" 2>&1 &
    PIDS[$id]=$!
}

stop_node() {
    kill "${PIDS[$1]}" 2>/dev/null || true
    wait "${PIDS[$1]}" 2>/dev/null || true
    unset "PIDS[$1]"
}

# Echo the id of the single leader among the given nodes (waits up to 30s).
wait_leader() {
    for _ in $(seq 1 60); do
        local leaders=()
        for n in "$@"; do
            if state "$n" 2>/dev/null | jq -e '.role == "Leader"' >/dev/null; then leaders+=("$n"); fi
        done
        if [ "${#leaders[@]}" -eq 1 ]; then echo "${leaders[0]}"; return 0; fi
        sleep 0.5
    done
    fail "no single leader among nodes $*"
}

# Wait until every given node has the expected configuration, committed (60s).
wait_config() { # expected nodes...
    local expected=$1; shift
    for _ in $(seq 1 120); do
        local ok=1
        for n in "$@"; do
            [ "$(config_of "$n" 2>/dev/null || true)" = "$expected" ] || ok=0
        done
        [ "$ok" -eq 1 ] && return 0
        sleep 0.5
    done
    for n in "$@"; do echo "  node $n: $(config_of "$n" 2>/dev/null || echo unreachable)"; done
    fail "configuration did not become '$expected' on nodes $*"
}

cluster() { # leader-id args...
    local leader=$1; shift
    "$CLI" --master "127.0.0.1:$((GRPC_BASE + leader))" cluster "$@"
}

echo "=== Dynamic Raft membership test ==="
cargo build --release -p dfs-metaserver --bin master -p dfs-client --bin dfs_cli

echo ""
echo "--- Phase 1: initial 3-node cluster ---"
start_node 1 2 3
start_node 2 1 3
start_node 3 1 2
LEADER=$(wait_leader 1 2 3)
echo "Leader: node $LEADER"
wait_config "Simple 0 1,2,3" 1 2 3
echo "✅ 3 nodes agree on configuration {1,2,3}"

echo ""
echo "--- Phase 2: add node 4 (catch-up, then joint consensus) ---"
start_node 4
cluster "$LEADER" add-server 4 "$(http_url 4)"
# C-old,new (version 1) then C-new (version 2), replicated to the new node too
wait_config "Simple 2 1,2,3,4" 1 2 3 4
LEADER=$(wait_leader 1 2 3 4)
leader_commit=$(state "$LEADER" | jq '.commit_index')
for _ in $(seq 1 20); do
    [ "$(state 4 | jq '.last_applied')" -ge "$leader_commit" ] && break
    sleep 0.5
done
[ "$(state 4 | jq '.last_applied')" -ge "$leader_commit" ] || fail "node 4 did not catch up to commit index $leader_commit"
[ "$(state 4 | jq -r '.role')" = "Follower" ] || fail "node 4 should be a follower"
echo "✅ node 4 joined: configuration {1,2,3,4} on all nodes, log caught up"

echo ""
echo "--- Phase 3: invalid changes are rejected ---"
if out=$(cluster "$LEADER" add-server 4 "$(http_url 4)" 2>&1); then
    fail "adding an existing member succeeded: $out"
fi
echo "$out" | grep -q "already exists" || fail "unexpected error for duplicate add: $out"
if out=$(cluster "$LEADER" remove-server 9 2>&1); then
    fail "removing an unknown server succeeded: $out"
fi
echo "$out" | grep -q "not a member" || fail "unexpected error for unknown remove: $out"
follower=$(for n in 1 2 3 4; do [ "$n" != "$LEADER" ] && echo "$n" && break; done)
if out=$(cluster "$follower" remove-server 4 2>&1); then
    fail "a follower accepted a membership change: $out"
fi
echo "$out" | grep -q "Not Leader" || fail "unexpected error from follower: $out"
wait_config "Simple 2 1,2,3,4" 1 2 3 4
echo "✅ duplicate add, unknown remove and follower request rejected; configuration unchanged"

echo ""
echo "--- Phase 4: remove a follower ---"
VICTIM=$(for n in 4 3 2 1; do [ "$n" != "$LEADER" ] && echo "$n" && break; done)
REST=()
for n in 1 2 3 4; do [ "$n" != "$VICTIM" ] && REST+=("$n"); done
EXPECTED_MEMBERS=$(IFS=,; echo "${REST[*]}")
cluster "$LEADER" remove-server "$VICTIM"
wait_config "Simple 4 $EXPECTED_MEMBERS" "${REST[@]}"
# The removed node keeps running. The leader stops replicating to it once it
# appends C-new, so it keeps the joint configuration, counts itself and
# campaigns every election timeout with a higher term. The members, hearing
# from the leader, must ignore it.
term_before=$(state "$LEADER" | jq '.current_term')
sleep 8
[ "$(state "$VICTIM" | jq '.current_term')" -gt "$term_before" ] || fail "the removed node did not campaign; the check below proves nothing"
[ "$(wait_leader "${REST[@]}")" = "$LEADER" ] || fail "leadership changed after removing a follower"
[ "$(state "$LEADER" | jq '.current_term')" = "$term_before" ] || fail "term changed after removing a follower"
stop_node "$VICTIM"
echo "✅ node $VICTIM removed and still campaigning; leader $LEADER stable in term $term_before"

echo ""
echo "--- Phase 5: remove the leader ---"
OLD_LEADER=$LEADER
REMAINING=()
for n in "${REST[@]}"; do [ "$n" != "$OLD_LEADER" ] && REMAINING+=("$n"); done
EXPECTED_MEMBERS=$(IFS=,; echo "${REMAINING[*]}")
# Node 5 joins in Phase 6; it is started now so that it can be added as soon
# as a new leader is elected.
start_node 5
cluster "$OLD_LEADER" remove-server "$OLD_LEADER"
NEW_LEADER=$(wait_leader "${REMAINING[@]}")
echo "✅ leader $OLD_LEADER removed; node $NEW_LEADER leads"

echo ""
echo "--- Phase 6: the shrunken cluster still commits ---"
commit_before=$(state "$NEW_LEADER" | jq '.commit_index')
# Sent at once: the new leader may not have committed C-new yet (it commits
# it with its NoOp), and then holds the request until it has.
cluster "$NEW_LEADER" add-server 5 "$(http_url 5)"
ALL=("${REMAINING[@]}" 5)
wait_config "Simple 8 $EXPECTED_MEMBERS,5" "${ALL[@]}"
[ "$(state "$OLD_LEADER" | jq -r '.role')" != "Leader" ] || fail "removed leader $OLD_LEADER did not step down"
[ "$(state "$NEW_LEADER" | jq '.commit_index')" -gt "$commit_before" ] || fail "commit index did not advance"
stop_node "$OLD_LEADER"
echo "✅ node 5 added to {$EXPECTED_MEMBERS} right after the election"

echo ""
echo "✅ Dynamic membership test passed"
