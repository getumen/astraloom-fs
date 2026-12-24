# Fault-injection tests

Shell tests that stop, kill or cut off parts of a Docker cluster and check that data stays readable and metadata stays consistent. Each script starts its own cluster and tears it down on exit.

## Running

The scripts start containers with `--no-build`, so build the images first. Containers have fixed names and ports: run one script at a time.

```bash
bash test_scripts/generate_certs.sh
source test_scripts/lib/gateway.sh     # secrets for the S3 gateway, which compose needs
docker compose build
bash test_scripts/chaos_test.sh
```

`./run_all_tests.sh` does all of that and runs every script in `test_scripts/` in order, stopping at the first failure. `START_FROM=<script>.sh ./run_all_tests.sh` resumes from a given script.

The cluster (`docker-compose.yml`) has three Masters, each with a replica of every range of the metadata, four ChunkServers and an S3 gateway. A fourth Master is started by the tests that need one.

## ChunkServer failures

With 4 ChunkServers and 3 copies per block, a file stays readable with any one ChunkServer down.

| Script | What it does |
|--------|--------------|
| `simple_chaos_test.sh` | uploads a small file, stops `chunkserver1`, reads the file, restarts the server and reads again |
| `chaos_test.sh` | stops each of `chunkserver1` and `chunkserver2` in turn and reads a 10 MB file each time; then stops `master1` and reads it through another Master |
| `replica_healing_test.sh` | stops a ChunkServer that holds a copy and waits for the Master to record a new copy on a live server that has the block on disk |
| `silent_rack_test.sh` | a Master that does not reach the ChunkServers of one rack leads ranges; every block keeps its copy in that rack |

## Master failures

| Script | What it does |
|--------|--------------|
| `ranges_test.sh` | kills, pauses, stops and cuts off Masters that lead ranges, and kills a ChunkServer, each while a workload runs whose history must be linearizable; then replaces a Master that is lost with its disk |
| `merge_test.sh` | checks a history while ranges merge |
| `finding_masters_test.sh` | cuts a Master off that still answers ChunkServers, and replaces all first Masters |
| `two_machines_test.sh` | loses one of two machines while clients write; the other recovers with every acknowledged file |

## Linearizability

`dfs_cli workload` records a history of concurrent operations, and `dfs_cli check-history` checks it. `ranges_test.sh` and `merge_test.sh` use them; a round fails if the history is not linearizable or if fewer than 25 operations succeeded, so that a cluster that rejects everything does not pass. By hand, against the default cluster:

```bash
docker exec dfs-chunkserver1 /app/dfs_cli check-history --self-test
docker exec dfs-chunkserver1 /app/dfs_cli \
  workload --ops 50 --clients 5 --key-space 4 --rename-ratio 0.3 --history /tmp/hist.jsonl
docker exec dfs-chunkserver1 /app/dfs_cli check-history /tmp/hist.jsonl
```

## Manual checks

```bash
docker compose up -d
CLI="docker exec dfs-master1 /app/dfs_cli"
docker exec dfs-master1 sh -c 'head -c 1048576 /dev/urandom > /tmp/f.bin'
$CLI put /tmp/f.bin /f.bin

docker compose stop chunkserver-extra
$CLI get /f.bin /tmp/f.out && docker exec dfs-master1 cmp /tmp/f.bin /tmp/f.out

docker compose restart master1
$CLI nodes                                      # the Masters, and how many ranges each has
curl -s --cacert certs/ca.crt https://localhost:8081/raft/state | jq .ranges

docker compose logs -f master1
docker compose down -v                          # remove the cluster and its volumes
```

Ports 8081, 8091 and 8101 are the HTTP ports of the three Masters.
