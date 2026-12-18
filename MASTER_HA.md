# Master high availability

Metadata lives in two kinds of Raft groups, both run by the same Raft implementation (`dfs/metaserver/src/simple_raft.rs`):

| Group | Binary | State |
|-------|--------|-------|
| Config Servers | `config_server` | the ShardMap: shards, their Masters, and which shard owns which key range |
| One group per shard | `master` | the shard's files, block locations, ChunkServers, transaction records |

A group of N nodes keeps working while a majority is up: 3 nodes tolerate 1 failure, 5 tolerate 2. Clients fetch the ShardMap from the Config Servers and send each metadata request to the leader of the shard that owns the path. Key ranges and splits are described in [DYNAMIC_SHARDING.md](DYNAMIC_SHARDING.md).

## Raft

- **Election**: each node waits a random 1.5 to 3 seconds without hearing from a leader before it starts an election. The leader sends heartbeats every 100 ms tick.
- **Writes**: the leader appends the command, replicates it, and replies only after a majority has committed it. Events are taken from the inbox in batches of up to 256.
- **Reads**: metadata reads are linearizable. The leader records its commit index and confirms with a majority that it is still leader before answering (ReadIndex). A follower replies `Not Leader` with the leader's address, and the client retries there.
- **Storage**: the log, term, vote and snapshot are kept in RocksDB under `<--storage-dir>/raft_node_<id>`.
- **Snapshots**: when more than 100 entries are in the log, a node snapshots its applied state and truncates the log. A follower that has fallen behind the snapshot receives it from the leader.
- **Transport**: Raft RPCs are HTTPS requests to `/raft/vote`, `/raft/append`, `/raft/snapshot` and `/raft/timeout_now` on each node's `--http-port`, with mutual TLS: a node presents its certificate, and accepts Raft RPCs only from certificates of the cluster CA with its own role (master or config). See [docs/internal_tls.md](docs/internal_tls.md).

## Running a group

Each node needs a unique `--id`, the other members in `--peers` (comma-separated `ID=URL`, where the URL is the `https://` URL of the peer's HTTP port), its own Raft URL in `--raft-url` (the `https://` URL of its own HTTP port, as its peers reach it), its own `--storage-dir`, and the cluster CA and its certificate (`--ca-cert`, `--tls-cert`, `--tls-key`; `bash test_scripts/generate_certs.sh` makes test ones in `certs/`). `--advertise-addr` is the gRPC address registered in the ShardMap and sent to clients as the leader hint. The configuration the leader replicates names every member by its Raft URL, its own included, and the other members send Raft RPCs to those URLs, so `--raft-url` must be reachable from them; every URL is checked to be `https://HOST:PORT` at start. A three-node shard on one host:

```bash
for i in 1 2 3; do
  peers=$(for j in 1 2 3; do [ $j != $i ] && printf '%s=https://127.0.0.1:1808%s,' $j $j; done)
  ./target/release/master --id $i \
    --addr 127.0.0.1:1505$i --advertise-addr 127.0.0.1:1505$i \
    --http-port 1808$i --raft-url https://127.0.0.1:1808$i --peers "${peers%,}" \
    --ca-cert certs/ca.crt --tls-cert certs/master.crt --tls-key certs/master.key \
    --storage-dir /tmp/shard-1/node$i --shard-id shard-1 &
done
curl -s --cacert certs/ca.crt https://127.0.0.1:18081/raft/state | jq '{role, current_term, commit_index}'
```

Without `--config-servers` a Master serves every path itself; with it, the Master registers with the Config Servers and serves the ranges the ShardMap gives its shard.

`config_server` takes the same `--id`, `--peers`, `--raft-url`, `--http-port`, `--advertise-addr` and `--storage-dir` flags. A peer given as a bare URL gets its ID from a Kubernetes pod name (`...metaserver-N...` or `...configserver-N...` becomes ID N+1); this is what the Helm chart uses.

The default `docker-compose.yml` runs one Config Server and one Master per shard, so it shows sharding but not failover. The Helm chart (`deploy/`) runs one replica of each by default; raise the replica counts for real groups.

## Membership changes

A Master group's membership can change at runtime. Send the request to the leader, with an admin certificate (`--ca-cert`, `--tls-cert`, `--tls-key`, or `DFS_CA_CERT`, `DFS_TLS_CERT`, `DFS_TLS_KEY`):

```bash
dfs_cli --master <leader-grpc> cluster info
dfs_cli --master <leader-grpc> cluster add-server 4 https://<new-node-host>:<http-port>
dfs_cli --master <leader-grpc> cluster remove-server 2
```

- Start the new node first, with `--join` instead of `--peers` and `--raft-url`; the URL given to `add-server` becomes its entry in the configuration, and an address that is not `https://HOST:PORT` is rejected. It is not a voter, and does not campaign, until a configuration in its log or snapshot names it, so it cannot form a majority of its own before the add, after an abandoned add, or while it catches up. `--peers` is for the initial members of a new group only.
- An added server first receives the log as a non-voting member. Once its log matches the leader's commit index for 10 consecutive rounds, the leader commits the joint configuration (old and new members, which needs a majority of each), then the new configuration. An add that does not catch up within 30 seconds is abandoned.
- A removal goes straight to the joint configuration. Removing the leader works: it steps down once the new configuration is committed, and the remaining members elect a leader.
- Only one change runs at a time. Adding an existing member, removing an unknown one, removing every member, or sending the request to a follower is rejected.
- `GET /raft/state` shows `cluster_config` (`Simple` or `Joint`, with its members and version) and `config_change_state`.

Config Servers have no membership RPC; their members are fixed by `--peers`. See [test_scripts/DYNAMIC_MEMBERSHIP_TESTS.md](test_scripts/DYNAMIC_MEMBERSHIP_TESTS.md).

## Safe mode

A Master starts in safe mode and rejects metadata writes (create, delete, allocate, rename, compose, shuffle) until at least one ChunkServer has registered and 99% of the known blocks have been reported, or 60 seconds have passed. An operator can hold a Master in safe mode:

```bash
dfs_cli --master http://<master-grpc> safe-mode get
dfs_cli --master http://<master-grpc> safe-mode enter   # stays until "leave"
dfs_cli --master http://<master-grpc> safe-mode leave
```

## Fencing stale leaders

A Master that lost leadership may not know it yet. ChunkServers reject block writes, replications and deletes carrying a Raft term older than the newest they have seen, so such a Master cannot change block data after its successor has reached the server. See [REPLICATION.md](REPLICATION.md#epoch-fencing).

## Cross-shard rename

A rename whose source and destination belong to different shards runs a two-phase commit with presumed abort. The source shard coordinates; every step is a Raft entry on the shard that takes it:

1. The coordinator creates a transaction record, which locks both paths. Creates, deletes and other renames of a locked path fail until the transaction ends.
2. It sends `PrepareTransaction`; the destination shard checks the destination and records the transaction as prepared.
3. The coordinator commits its record and sends `CommitTransaction`; the destination creates the file.
4. Only after the destination confirms does the coordinator delete the source.

Recovery runs on every Master:

- A coordinator retries the commit of transactions that were committed or prepared but not acknowledged.
- A participant holding a prepared transaction asks the coordinator with `InquireTransaction`. It applies the outcome if the coordinator answers committed or aborted. If the coordinator has no record, it aborts after 60 inquiries (presumed abort).
- Timed-out pending transactions are aborted, and finished records are removed later.

`formal/tla/Rename.tla` (crashes, lost replies, recovery) and `formal/tla/RenameConcurrent.tla` (concurrent renames, deletes and creates under the path locks) model this protocol; see [formal/README.md](formal/README.md) for their scope.

## HTTP endpoints

| Endpoint | Master | Config Server |
|----------|--------|---------------|
| `GET /health` | yes | no |
| `GET /raft/state` | yes | no |
| `GET /metrics` (Prometheus: `raft_role`, `raft_current_term`, `raft_commit_index`, `dfs_master_safe_mode_status`, ...) | yes | no |
| `GET /shards` (ShardMap view) | yes | yes |

## Tests

| Script | What it does |
|--------|--------------|
| `test_scripts/dynamic_membership_test.sh` | local processes, no Docker: adds and removes Masters, including the leader |
| `test_scripts/cluster_membership_test.sh` | `cluster info` against each shard's Master |
| `test_scripts/transaction_abort_test.sh` | a cross-shard rename with the destination shard stopped fails and keeps the source |
| `test_scripts/fault_recovery_test.sh` | shards are stopped and killed during a cross-shard rename; the source survives and the destination is not created |
| `test_scripts/transaction_recovery_test.sh` | cross-shard renames before and after the coordinator is killed and restarted |
| `test_scripts/linearizability_test.sh` | concurrent workloads under Master and ChunkServer kills and network partitions, checked for linearizability |

`CHAOS_TEST.md` lists the fault-injection tests.
