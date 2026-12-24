# Masters that docker-compose.yml does not have, and networks that cut some off.
# Source after setting COMPOSE; the sourcing script calls remove_extra on exit.

NETWORK="$(basename "$PWD")_dfs-network"
SIDE=dfs-side # a second network, for those who may still reach each other

remove_extra() {
    docker rm -f dfs-master5 dfs-master6 >/dev/null 2>&1 || true
    $COMPOSE down -v >/dev/null 2>&1 || true
    docker network rm "$SIDE" >/dev/null 2>&1 || true
}

# What the Master in the container $1 says about its ranges, a line for each it
# leads: "<range> <member>,...". It is asked from inside the cluster, because a
# container that is taken off a network loses its published ports.
led_by() {
    docker exec "$1" curl -ks -m 3 https://localhost:8080/raft/state 2>/dev/null |
        jq -r '.ranges[] | select(.leads) | "\(.range) \(.members | sort | join(","))"' || true
}

# Waits until the Masters "$2"... (containers) lead at least $1 ranges, all with
# a replica on each of the nodes $MEMBERS ("2,3,4") and no other.
wait_members() {
    local least=$1 all total good m
    shift
    for _ in $(seq 1 240); do
        all=$(for m in "$@"; do led_by "$m"; done)
        total=$(echo "$all" | grep -c . || true)
        good=$(echo "$all" | grep -c " $MEMBERS\$" || true)
        [ "$total" -ge "$least" ] && [ "$total" -eq "$good" ] && return 0
        sleep 1
    done
    echo -e "ranges not on $MEMBERS:\n$all"
    return 1
}

# A new Master with the id $1, which enters through the peers $2 ("3=https://...").
# It runs as root, as those of docker-compose.yml do, to read the keys in certs/.
new_master() {
    docker run -d --user root --name "dfs-master$1" --network "$NETWORK" --network-alias "master$1" \
        -v "$PWD/certs:/certs:ro" -e RUST_LOG=info,raftstore=warn \
        -e RANGE_SPLIT_BYTES -e NODE_DEAD_SECS -e HEAL_SETTLE_SECS -e HEAL_INTERVAL_SECS \
        "$(docker inspect -f '{{.Config.Image}}' dfs-master4)" \
        /app/master --new-node --addr 0.0.0.0:50051 --id "$1" --peers "$2" \
        --raft-url "https://master$1:8080" --http-port 8080 --storage-dir /data/raft \
        --advertise-addr "dfs-master$1:50051" --ca-cert /certs/ca.crt \
        --tls-cert /certs/master.crt --tls-key /certs/master.key >/dev/null
}
