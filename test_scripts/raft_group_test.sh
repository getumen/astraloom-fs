#!/bin/bash
# ============================================================================
# Raft groups of three, bootstrapped statically (Docker)
#
# One shard served by three Masters and three Config Servers, each started
# with --peers and its own --raft-url, as a deployment starts them
# (test_scripts/compose/raft-group.yml). The other Docker tests run one
# Master per shard and one Config Server, and dynamic_membership_test.sh
# advertised each node's Raft URL as its gRPC address, so none of them saw a
# configuration that names a member by its gRPC address.
#
#   1. every member of each group knows a leader, the same one, its commit
#      index matches the leader's, and its configuration names every member
#      by its Raft URL;
#   2. each Master follower in turn is stopped while the leader commits
#      enough entries to compact its log, and catches up from the leader's
#      snapshot, which carries the leader's configuration;
#   3. the Master leader is stopped: the others elect a leader, and a write
#      succeeds; it is restarted: it rejoins, and a write succeeds;
#   4. a follower is stopped while the others compact, then the leader is
#      stopped and the follower restarted: it catches up from the new
#      leader's snapshot (ESCAPES 49);
#   5. the Config Server leader is stopped and restarted the same way.
#
# Before the fix of ESCAPES 47 a node's own entry was its gRPC address
# ("dfs-rg-master1:50051"): a follower that took it from the snapshot could
# never send it a Raft RPC, so the restarted old leader never heard from the
# new one, campaigned at an ever higher term, and (ESCAPES 48) fenced the
# ChunkServers with that term, so every write failed.
# ============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
source test_scripts/lib/tls.sh

# Every image of the Dockerfile holds every binary; use the default stack's.
export DFS_IMAGE=${DFS_IMAGE:-$(basename "$PWD")-master1-shard1:latest}
if ! docker image inspect "$DFS_IMAGE" >/dev/null 2>&1; then
    docker compose build master1-shard1
fi
COMPOSE=(docker compose -p dfs-raft-group --project-directory . -f test_scripts/compose/raft-group.yml)
MASTERS=(master1 master2 master3)
CONFIGS=(config1 config2 config3)
CLI_IN=dfs-rg-chunkserver1
CONFIG_SERVERS=dfs-rg-config1:50050,dfs-rg-config2:50050,dfs-rg-config3:50050

cleanup() { "${COMPOSE[@]}" down -v >/dev/null 2>&1 || true; }
trap cleanup EXIT

fail() {
    {
        echo "❌ FAIL: $*"
        for n in "${MASTERS[@]}" "${CONFIGS[@]}"; do
            echo "--- $n: $(state "$n" 2>/dev/null | jq -c '{role, current_term, leader_id, commit_index}' 2>/dev/null || echo unreachable)"
            docker logs "dfs-rg-$n" 2>&1 | grep -E "WARN|ERROR|snapshot" | tail -8 || true
        done
        for n in 1 2 3; do
            echo "--- chunkserver$n"
            docker logs "dfs-rg-chunkserver$n" 2>&1 | grep -iE "stale|fence|term" | tail -5 || true
        done
    } >&2
    exit 1
}
pass() { echo "✅ $*"; }

state() { # node
    docker exec "dfs-rg-$1" curl -fsS --max-time 2 --cacert /certs/ca.crt https://localhost:8080/raft/state
}

# The id of the leader the given members of a group agree on, once each
# knows it, the leader is one of them and says it leads, and each has the
# leader's commit index (every node's own view; waits up to $TRIES s).
TRIES=60
agreed_leader() { # kind ids...
    local kind=$1; shift
    local i n s l c leader commit ok
    for i in $(seq 1 "$TRIES"); do
        ok=1 leader="" commit=""
        for n in "$@"; do
            s=$(state "$kind$n" 2>/dev/null) || { ok=0; break; }
            l=$(jq -r '.leader_id // empty' <<< "$s")
            c=$(jq -r '.commit_index' <<< "$s")
            if [ -z "$l" ] || { [ -n "$leader" ] && [ "$l" != "$leader" ]; }; then ok=0; break; fi
            if [ -n "$commit" ] && [ "$c" != "$commit" ]; then ok=0; break; fi
            leader=$l commit=$c
        done
        if [ "$ok" = 1 ] && [[ " $* " == *" $leader "* ]] &&
            [ "$(state "$kind$leader" 2>/dev/null | jq -r .role)" = Leader ]; then
            echo "$leader"
            return 0
        fi
        sleep 1
    done
    return 1
}

# Every member's configuration names every member by its Raft URL.
check_config() { # kind nodes...
    local kind=$1; shift
    local n want got
    want=$(jq -cn --arg k "$kind" '{"1": "https://dfs-rg-\($k)1:8080", "2": "https://dfs-rg-\($k)2:8080", "3": "https://dfs-rg-\($k)3:8080"}')
    for n in "$@"; do
        got=$(state "$n" | jq -c '.cluster_config.Simple.members')
        [ "$(jq -S . <<< "$got")" = "$(jq -S . <<< "$want")" ] ||
            fail "$n's configuration is $got, expected $want"
    done
}

cli() {
    docker exec "$CLI_IN" /app/dfs_cli --config-servers "$CONFIG_SERVERS" "$@"
}
WRITES=0
write_file() { # path: a write that must succeed (retried for up to 60 s)
    local i out
    for i in $(seq 1 20); do
        if out=$(cli put /etc/hostname "$1" 2>&1); then
            WRITES=$((WRITES + 1))
            return 0
        fi
        sleep 3
    done
    echo "$out" >&2
    fail "writing $1 failed"
}

echo "=== Raft groups of three, bootstrapped statically ==="
"${COMPOSE[@]}" down -v >/dev/null 2>&1 || true
"${COMPOSE[@]}" up -d

echo ""
echo "--- 1. every member knows the leader, with its commit index ---"
CL=$(agreed_leader config 1 2 3) || fail "the Config Servers do not agree on a leader"
ML=$(agreed_leader master 1 2 3) || fail "the Masters do not agree on a leader"
check_config config "${CONFIGS[@]}"
check_config master "${MASTERS[@]}"
pass "Config Server leader config$CL, Master leader master$ML; every configuration names its members by their Raft URLs"
write_file /rg/first
pass "a write succeeds"

echo ""
echo "--- 2. each follower catches up from the leader's snapshot ---"
for f in "${MASTERS[@]}"; do
    [ "$f" = "master$ML" ] && continue
    docker stop "dfs-rg-$f" >/dev/null
    # A put commits a few entries; the leader compacts its log past 100.
    docker exec "$CLI_IN" sh -c "for i in \$(seq 1 50); do
        /app/dfs_cli --config-servers $CONFIG_SERVERS put /etc/hostname /rg/$f/\$i >/dev/null || exit 1
    done" || fail "writes while $f was stopped failed"
    docker start "dfs-rg-$f" >/dev/null
    agreed_leader master 1 2 3 >/dev/null || fail "$f did not catch up"
    # grep -c reads every line: grep -q would end the pipe early (pipefail).
    [ "$(docker logs "dfs-rg-$f" 2>&1 | grep -c "installing snapshot")" -gt 0 ] ||
        fail "$f caught up without the leader's snapshot: the test did not cover it"
    pass "$f caught up from the leader's snapshot"
done
check_config master "${MASTERS[@]}"
write_file /rg/after-snapshots
pass "a write succeeds"

echo ""
echo "--- 3. the Master leader is stopped and restarted ---"
docker stop "dfs-rg-master$ML" >/dev/null
OTHERS=()
for n in 1 2 3; do [ "$n" != "$ML" ] && OTHERS+=("$n"); done
NEW=$(agreed_leader master "${OTHERS[@]}") || fail "no leader after master$ML stopped"
[ "$NEW" != "$ML" ] || fail "the stopped master$ML is still the leader"
write_file /rg/without-old-leader
pass "master$NEW leads without master$ML, and a write succeeds"
docker start "dfs-rg-master$ML" >/dev/null
LEADER=$(agreed_leader master 1 2 3) || fail "master$ML did not rejoin the group"
write_file /rg/old-leader-back
# The restarted node must stay a follower of the leader, not campaign.
sleep 10
[ "$(agreed_leader master 1 2 3)" = "$LEADER" ] || fail "the leader changed after master$ML rejoined"
write_file /rg/after-rejoin
pass "master$ML rejoined (leader master$LEADER), and writes succeed"

echo ""
echo "--- 4. a follower behind a new leader's snapshot catches up from it ---"
# F is stopped while the others commit and compact; the leader is stopped
# and F restarted, so G, whose log is longer, leads with a snapshot past F's
# last entry. Before ESCAPES 49's fix a new leader took every peer to hold
# its snapshot (match_index = its last_included_index), never sent F the
# snapshot, and with F behind for ever G had no majority to commit.
F="" G=""
for n in 1 2 3; do
    [ "$n" = "$LEADER" ] && continue
    if [ -z "$F" ]; then F=$n; else G=$n; fi
done
docker stop "dfs-rg-master$F" >/dev/null
docker exec "$CLI_IN" sh -c "for i in \$(seq 1 50); do
    /app/dfs_cli --config-servers $CONFIG_SERVERS put /etc/hostname /rg/behind/\$i >/dev/null || exit 1
done" || fail "writes while master$F was stopped failed"
SNAPS_BEFORE=$(docker logs "dfs-rg-master$F" 2>&1 | grep -c "installing snapshot" || true)
docker stop "dfs-rg-master$LEADER" >/dev/null
docker start "dfs-rg-master$F" >/dev/null
NEW=$(agreed_leader master "$F" "$G") || fail "master$F did not catch up with master$G"
[ "$NEW" = "$G" ] || fail "master$NEW leads, expected master$G, whose log is longer"
[ "$(docker logs "dfs-rg-master$F" 2>&1 | grep -c "installing snapshot")" -gt "$SNAPS_BEFORE" ] ||
    fail "master$F caught up without master$G's snapshot: the test did not cover it"
write_file /rg/behind-new-leader
pass "master$F caught up from the snapshot of the new leader master$G, and a write succeeds"
docker start "dfs-rg-master$LEADER" >/dev/null
agreed_leader master 1 2 3 >/dev/null || fail "master$LEADER did not rejoin the group"
write_file /rg/all-back
pass "master$LEADER rejoined, and a write succeeds"

echo ""
echo "--- 5. the Config Server leader is stopped and restarted ---"
docker stop "dfs-rg-config$CL" >/dev/null
OTHERS=()
for n in 1 2 3; do [ "$n" != "$CL" ] && OTHERS+=("$n"); done
NEW=$(agreed_leader config "${OTHERS[@]}") || fail "no Config Server leader after config$CL stopped"
[ "$NEW" != "$CL" ] || fail "the stopped config$CL is still the leader"
docker start "dfs-rg-config$CL" >/dev/null
agreed_leader config 1 2 3 >/dev/null || fail "config$CL did not rejoin the group"
check_config config "${CONFIGS[@]}"
write_file /rg/config-leader-back
pass "config$CL rejoined, and a write succeeds"

echo ""
echo "--- every file written is listed ---"
listed=$(cli ls | grep -c "^/rg/" || true)
[ "$listed" -ge "$WRITES" ] || fail "$listed files listed under /rg/, $WRITES written by write_file"
pass "$listed files listed"

echo ""
echo "🎉 Raft group test passed"
