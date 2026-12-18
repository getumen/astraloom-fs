# Fault-injection tests

Shell tests that stop, kill or cut off parts of a Docker cluster and check that data stays readable and metadata stays consistent. Each script starts its own cluster and tears it down on exit.

## Running

The scripts start containers with `--no-build`, so build the images first. Containers have fixed names and ports: run one script at a time.

```bash
docker compose build
bash test_scripts/chaos_test.sh
```

`./run_all_tests.sh` builds the images and runs every script in `test_scripts/` in order, stopping at the first failure. `START_FROM=<script>.sh ./run_all_tests.sh` resumes from a given script.

## Clusters

| Compose file | Topology |
|--------------|----------|
| `docker-compose.yml` | 1 Config Server; shards `shard-1` (paths before `/m`) and `shard-2` (paths from `/m`), one Master each; 4 ChunkServers shared by both shards; S3 gateway |
| `docker-compose.toxiproxy-sharded.yml` | 1 Config Server, one Master per shard, 3 ChunkServers (`chunkserver1-shard1`, `chunkserver-extra`, `chunkserver-extra2`), no S3 gateway. The Config Server, both Masters and `chunkserver1-shard1` are reached through Toxiproxy. Here `shard-2` owns paths before `/m` |

Each shard has a single Master, so these clusters test restarts and recovery, not Raft failover. [MASTER_HA.md](MASTER_HA.md#running-a-group) shows how to run a multi-node group; `test_scripts/dynamic_membership_test.sh` exercises one.

## ChunkServer failures

With 4 ChunkServers and 3 copies per block, a file stays readable with any one ChunkServer down.

| Script | What it does |
|--------|--------------|
| `simple_chaos_test.sh` | uploads a small file, stops `chunkserver1-shard1`, reads the file, restarts the server and reads again |
| `chaos_test_sharded.sh` | the same with a 10 MB file, comparing MD5 sums before, during and after the failure |
| `chaos_test.sh` | stops each of `chunkserver1-shard1` and `chunkserver1-shard2` in turn and reads a 10 MB file each time; then stops and restarts `master1-shard1` and reads it again |
| `replica_healing_test.sh` | stops a ChunkServer that holds a copy and waits for the Master to record a new copy on a live server that has the block on disk |

## Cross-shard transaction failures

| Script | What it does |
|--------|--------------|
| `transaction_abort_test.sh` | stops the destination shard's Master and renames a file across shards; the rename must fail with `Cross-shard prepare failed` and the source must stay intact |
| `fault_recovery_test.sh` | stops the destination shard, starts a cross-shard rename, kills the source shard's Master, restarts both; the source must be intact and the destination absent |
| `transaction_recovery_test.sh` | renames a file across shards; then kills the coordinator's Master, restarts it, checks the file survived, and renames it across shards again |

## Network faults

`network_partition_test.sh` uses Toxiproxy to isolate a Master, the Config Server or a ChunkServer, and to add latency or limit bandwidth. See [test_scripts/NETWORK_PARTITION_TESTS.md](test_scripts/NETWORK_PARTITION_TESTS.md).

## Linearizability

`linearizability_test.sh` runs a concurrent workload (5 clients, 50 operations each on 4 keys, 30% renames) on the Toxiproxy cluster and checks the recorded history with a linearizability checker, once per scenario:

| Scenario | Fault |
|----------|-------|
| `baseline` | none |
| `coordinator_kill` | kill `master1-shard1` for 30 s |
| `participant_kill` | kill `master1-shard2` for 30 s |
| `network_partition` | cut off `master1-shard1` for 30 s |
| `chunkserver_kill` | kill `chunkserver1-shard1` for 15 s |
| `leader_failover` | stop `master1-shard1` for 20 s |
| `delayed_commit` | add 10 s latency to `master1-shard2`, then kill `master1-shard1` |

A scenario fails if the history is not linearizable or if fewer than 25 operations succeeded, so that a cluster that rejects everything does not pass. Histories are copied to a temporary directory, or to `$LIN_ARTIFACT_DIR` if set.

The checker and workload are also available directly:

```bash
./target/release/dfs_cli check-history --self-test

# against the default cluster (docker compose up -d)
docker exec dfs-master1-shard1 /app/dfs_cli --config-servers config-server:50050 \
  workload --ops 50 --clients 5 --key-space 4 --rename-ratio 0.3 --history /tmp/hist.jsonl
docker exec dfs-master1-shard1 /app/dfs_cli check-history /tmp/hist.jsonl
```

## Manual checks

```bash
docker compose up -d --build
CLI="docker exec dfs-master1-shard1 /app/dfs_cli --config-servers config-server:50050"
docker exec dfs-master1-shard1 sh -c 'head -c 1048576 /dev/urandom > /tmp/f.bin'
$CLI put /tmp/f.bin /f.bin

docker compose stop chunkserver-extra
$CLI get /f.bin /tmp/f.out && docker exec dfs-master1-shard1 cmp /tmp/f.bin /tmp/f.out

docker compose restart master1-shard1           # safe mode lasts up to 60 s after a restart
curl -s --cacert certs/ca.crt https://localhost:8081/raft/state | jq '{role, current_term, commit_index}'

docker compose logs -f master1-shard1
docker compose down -v                          # remove the cluster and its volumes
```

Port 8081 is `master1-shard1`'s HTTP port and 8091 is `master1-shard2`'s.
