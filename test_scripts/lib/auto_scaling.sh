# Helpers for the docker-compose.auto-scaling.yml cluster (one shard that owns
# every path, one Master, a low split threshold). Source after setting COMPOSE.

CLI=(docker exec dfs-master-test /app/dfs_cli --config-servers config-server:50050)

pass() { echo "✅ $1"; }
fail() { echo -e "❌ FAIL: $1"; exit 1; }

# Number of key ranges in the Config Server's ShardMap.
range_count() {
    curl -s https://localhost:8090/shards | jq '.ranges | length' 2>/dev/null || echo 0
}

start_auto_scaling_cluster() {
    $COMPOSE down -v >/dev/null 2>&1 || true
    $COMPOSE up -d --no-build --force-recreate
    for _ in $(seq 1 60); do
        if [ "$(range_count)" -eq 1 ] &&
            [ "$(curl -s https://localhost:8092/shards | jq -c .self.owned 2>/dev/null)" != null ]; then
            return 0
        fi
        sleep 1
    done
    fail "the Master did not register its shard and load its range within 60s"
}

# Files on both sides of the hot prefix /hot/: before it, under it, after it.
FILES=(/a-before/keep.txt /hot/keep.txt /zzz-after/keep.txt)

put_files() {
    for f in "${FILES[@]}"; do
        docker exec dfs-master-test sh -c "echo 'content of $f' > /tmp/in.txt"
        "${CLI[@]}" put /tmp/in.txt "$f" >/dev/null 2>&1 || fail "put $f"
    done
}

# Every file must read back with its content.
check_files() {
    local f out
    for f in "${FILES[@]}"; do
        "${CLI[@]}" get "$f" /tmp/out.txt >/dev/null 2>&1 || fail "$f is unreadable ($1)"
        out=$(docker exec dfs-master-test cat /tmp/out.txt)
        [ "$out" = "content of $f" ] || fail "$f has the wrong content ($1): $out"
    done
    pass "all files read back intact ($1)"
}

# About 10 requests per second on /hot/ for $1 seconds.
hot_load() {
    docker exec dfs-master-test bash -c "
        end=\$((SECONDS + $1))
        while [ \$SECONDS -lt \$end ]; do
            for i in \$(seq 1 10); do
                /app/dfs_cli --config-servers config-server:50050 inspect /hot/keep.txt >/dev/null 2>&1 &
            done
            sleep 1
        done
        wait"
}
