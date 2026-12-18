# Network partition tests

`test_scripts/network_partition_test.sh` injects network faults with [Toxiproxy](https://github.com/Shopify/toxiproxy) into a sharded Docker cluster and checks what still works.

## Topology

The test uses `docker-compose.toxiproxy-sharded.yml`. Each proxied service advertises its Toxiproxy address, so other services and clients reach it only through the proxy, and a toxic on the proxy really cuts it off:

| Proxy | Listens on | Upstream | Role |
|-------|-----------|----------|------|
| `config-server` | `toxiproxy:60150` | `dfs-config-server:50050` | Config Server |
| `master1-shard1` | `toxiproxy:60151` | `dfs-master1-shard1:50051` | Master of `shard-1` (paths from `/m`) |
| `master1-shard2` | `toxiproxy:60161` | `dfs-master1-shard2:50051` | Master of `shard-2` (paths before `/m`) |
| `chunkserver1-shard1` | `toxiproxy:60152` | `dfs-chunkserver1-shard1:50052` | ChunkServer |

`chunkserver-extra` and `chunkserver-extra2` are not proxied. The script creates the proxies through the Toxiproxy HTTP API (`localhost:8474`) before starting the DFS services. All probes run `dfs_cli` inside `dfs-chunkserver-extra`, so they go through the proxies.

Each shard has one Master, so the test covers isolating a shard, not Raft leader election within a shard.

## Running

Requires Docker, `curl` and `jq`. The script starts containers with `--no-build`, so build the images first; it stops the cluster on exit. Do not run another Docker test at the same time.

```bash
docker compose build
bash test_scripts/network_partition_test.sh
```

Setup waits for both shards to appear in the Config Server's `GET /shards` (host port 8080), writes one seed file per shard (`/z_np_seed.txt` and `/a_np_seed.txt`) and reads them back.

## Tests

| # | Fault | Passes if |
|---|-------|-----------|
| 1 | `timeout` toxic (connection black-holed) on `master1-shard1` | `cluster info` through the proxy fails; `shard-2`'s seed file stays readable; after the toxic is removed, `shard-1` answers and its seed file reads back |
| 2 | 500 ms latency (50 ms jitter) on `master1-shard1` | `cluster info` through the proxy still succeeds and takes at least 400 ms |
| 3 | `timeout` toxic on `config-server` | both shards accept a new file and return it; the probes name both Masters with `--master` and do not ask the Config Server |
| 4 | `timeout` toxic on `chunkserver1-shard1` | both seed files stay readable from the other copies |
| 5 | bandwidth of `master1-shard2` limited to 1 KB/s | `cluster info` on `master1-shard1` takes under 2 s and `shard-1`'s seed file reads back |

Toxics apply to the downstream direction. Tests 1 and 2 also fail if the probe did not observe the fault, so a toxic that silently did nothing cannot make them pass. The script prints `Results: N passed, M failed` and exits non-zero on any failure.

## Inspecting a fault by hand

Start `toxiproxy` alone, create the four proxies as `setup_cluster` in the script does, then start the other services with `docker compose -f docker-compose.toxiproxy-sharded.yml up -d --no-build`. Then:

```bash
curl -s localhost:8474/proxies | jq 'map_values(.toxics)'
curl -s -X POST localhost:8474/proxies/master1-shard1/toxics \
  -d '{"name":"isolate","type":"timeout","stream":"downstream","attributes":{"timeout":0}}'
docker exec dfs-chunkserver-extra timeout 15 /app/dfs_cli --max-retries 1 \
  --master toxiproxy:60151 cluster info      # fails while isolated
curl -s -X DELETE localhost:8474/proxies/master1-shard1/toxics/isolate
docker compose -f docker-compose.toxiproxy-sharded.yml down -v
```

## Related

- `test_scripts/linearizability_test.sh` uses the same cluster and proxies to check linearizability under partitions and crashes; see [CHAOS_TEST.md](../CHAOS_TEST.md#linearizability).
- [DYNAMIC_MEMBERSHIP_TESTS.md](DYNAMIC_MEMBERSHIP_TESTS.md) covers Raft membership changes on a multi-node Master group.
