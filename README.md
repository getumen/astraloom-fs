# Astraloom FS

Astraloom FS is a self-hosted, S3-compatible object store written in Rust, with the file-system semantics that Hadoop and Spark need: an object overwrite is atomic, and a file can be renamed atomically, also between shards. The protocols behind these guarantees are checked with formal methods: TLA+ models tied to the code by conformance tests, and Verus proofs of parts of the ChunkServer.

It has not been released. Formats and interfaces still change without migration.

## Architecture

```
Config Servers (Raft group) — own the ShardMap: which shard serves which path range
     │
     ├── shard-1: Masters (Raft group) — metadata for ["", /m)
     └── shard-2: Masters (Raft group) — metadata for [/m, end)
              │
         ChunkServers — block data (replication pipeline or erasure coding)

S3 gateway (s3-server) — S3 REST API on top of the client library
```

- **Masters** hold file metadata in Raft (a custom implementation with snapshots and joint-consensus membership changes). Clients get the ShardMap from a Config Server and send metadata requests to the leader of the shard that owns the path.
- **ChunkServers** store blocks. Writes go through a synchronous replication pipeline (3 replicas). Cold files are moved to cold storage and later converted to Reed-Solomon erasure coding (RS(6,3) by default); the shards are written before the metadata changes.
- **The S3 gateway** maps an object `<bucket>/<key>` to the file `/<bucket>/<key>`.
- **Mutual TLS** protects every internal connection: each process presents a certificate of the cluster CA whose subjectAltName names its role (`master.dfs.internal`, `chunkserver.dfs.internal`, ...), and each server checks the role of the caller per RPC. Only the gateway's S3 port is public. See [docs/internal_tls.md](docs/internal_tls.md).

Binaries: `master`, `config_server`, `chunkserver`, `dfs_cli` (CLI) and `s3-server` (S3 gateway), plus `audit_reader` for the gateway's audit log.

## Guarantees

- **Atomic object writes.** A PUT stages its blocks where readers cannot see them, then publishes data and metadata in one Raft commit. A reader sees the old version or the new one, never a 404 in between. Conditional writes (`If-None-Match: *`, `If-Match`, GCS `x-goog-if-generation-match`) are decided at that commit, and a commit retried after a lost reply returns the first attempt's result. Objects of up to 5 GiB per PUT or part are stored as blocks of at most 64 MiB.
- **Atomic rename.** Renaming a file is one Raft command within a shard, and a two-phase commit with Presumed Abort recovery between shards. Path locks keep a rename and a concurrent delete, create or rename of the same paths from both succeeding.
- **Strong consistency.** Reads and listings after a successful write see it.
- **Epoch fencing.** ChunkServers track the highest Raft term they have seen and reject writes from a deposed leader.
- **Range splits.** A key range can be moved to a standby shard while clients keep reading and writing (`dfs_cli split`, or automatically with the Master's `--auto-split`, off by default).
- **Storage reclamation.** Blocks of overwritten and deleted versions are deleted after a grace period, and writes whose client went away are aborted after a timeout. A bucket is deleted in one step, atomically with the writes to it.

[S3_COMPATIBILITY.md](S3_COMPATIBILITY.md) has the details, the comparison with Amazon S3 and GCS, and the known gaps. [formal/README.md](formal/README.md) states what each formal check covers and what it leaves out.

## Formal checks

| Check | Tie to the code |
| :-- | :-- |
| TLA+ `ObjectPut`, `ShardSplit`, `BlockLocations`, `RenameConcurrent`, `EcConvert`, `BlockGc`, `BucketDelete` | a conformance test runs the model's actions on the Master's real apply functions and checks the model's invariants |
| TLA+ `Epoch`, `Rename` (crashes and recovery) | none: kept in step with the code by hand |
| Lean: what an access key, a role and a policy allow in the S3 gateway, and what a signature is for | the Rust functions give the same for every input: by a test with all of them, or by Verus where they have no bound |
| Verus: read-bound arithmetic, `epoch.rs`, `fence.rs` | verifies the Rust code itself |

Each TLA+ model comes with broken variants that TLC must reject. To run all checks (Linux x86_64; it downloads pinned Verus, TLA+ and Lean tools):

```bash
./formal/run_local.sh
```

## Build

Requirements: Rust 1.91 or later and `protoc` (the Protocol Buffers compiler).

```bash
cargo build --release
# target/release/{master,config_server,chunkserver,dfs_cli,s3-server,audit_reader}
```

## Quick start (Docker Compose)

`docker-compose.yml` starts one Config Server, three Masters that hold the metadata together, four ChunkServers and the S3 gateway. It needs three secrets, which have no defaults; `docker compose` reads them from `.env` in this directory:

```bash
bash test_scripts/generate_certs.sh   # throwaway cluster CA and certificates in certs/
cat > .env <<END
S3_ACCESS_KEY=admin
S3_SECRET_KEY=$(openssl rand -hex 20)
SSE_MASTER_KEY=$(openssl rand -hex 32)
END
docker compose up -d --build
```

`S3_ACCESS_KEY` and `S3_SECRET_KEY` are the key pair for the S3 API. `SSE_MASTER_KEY` encrypts the objects: without it they cannot be read again.

| Host port | Service |
| :-- | :-- |
| 9000 | S3 gateway |
| 8080 | Config Server HTTPS (`/shards`) |
| 8081, 8091, 8101 | HTTPS of the three Masters (`/health`, `/metrics`, `/raft/state`) |

The HTTP ports serve HTTPS with the cluster CA: `curl --cacert certs/ca.crt https://localhost:8081/raft/state`. The Raft endpoints on them need a Master or Config Server certificate.

### CLI

The gRPC ports are not published, so run `dfs_cli` inside a container, where `DFS_CA_CERT`, `DFS_TLS_CERT` and `DFS_TLS_KEY` give it the admin certificate:

```bash
CLI="docker exec dfs-master1 /app/dfs_cli --config-servers config-server:50050"
$CLI put /etc/hostname /hello.txt
$CLI ls
$CLI rename /hello.txt /world.txt
$CLI inspect /world.txt             # metadata and block locations
$CLI get /world.txt /tmp/world.txt
```

Other commands: `delete`, `split`, `move-block`, `shuffle`, `cluster` (Raft membership), `safe-mode`, `benchmark`, `presign`, `workload` and `check-history`. See `dfs_cli --help`.

### S3 API

Every request has to be signed with a key that the gateway knows. Use the one in `.env`:

```bash
. ./.env
export AWS_ACCESS_KEY_ID=$S3_ACCESS_KEY AWS_SECRET_ACCESS_KEY=$S3_SECRET_KEY AWS_DEFAULT_REGION=us-east-1
aws --endpoint-url http://localhost:9000 s3 mb s3://my-bucket
aws --endpoint-url http://localhost:9000 s3 cp README.md s3://my-bucket/readme.md
aws --endpoint-url http://localhost:9000 s3 ls s3://my-bucket/
```

That key may do everything. Give each application a key of its own, which can only read or write in the buckets that it needs: [S3_COMPATIBILITY.md](S3_COMPATIBILITY.md#access-keys).

Spark and Hadoop (S3A): set `fs.s3a.endpoint=http://<host>:9000` and `fs.s3a.path.style.access=true`. The gateway supports SigV4 (headers and presigned URLs), OIDC `AssumeRoleWithWebIdentity`, IAM roles and policies, bucket policies, server-side encryption and an audit log; [S3_COMPATIBILITY.md](S3_COMPATIBILITY.md) lists its settings.

## Tests

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

The Docker integration suite runs every `test_scripts/*.sh` in order, each against a fresh Compose cluster. It needs docker, jq, nc, openssl, the AWS CLI and some Python packages, and checks for them first:

```bash
python3 -m venv .venv && . .venv/bin/activate && pip install -r test_scripts/requirements.txt
./run_all_tests.sh                      # the whole suite; START_FROM=<script> resumes
bash test_scripts/rename_test.sh        # one test
```

Containers have fixed names and ports, so run one Docker test at a time.

Linearizability: `dfs_cli workload` records a history of concurrent operations and `dfs_cli check-history` checks it (`--self-test` tests the checker). `test_scripts/linearizability_test.sh` runs the workload under seven scenarios (baseline, coordinator and participant kills, network partition, ChunkServer kill, leader failover, delayed commit) with Toxiproxy.

## Documentation

- [S3_COMPATIBILITY.md](S3_COMPATIBILITY.md) — object semantics, guarantees, comparison with S3 and GCS, known gaps, gateway settings
- [formal/README.md](formal/README.md) — TLA+ models, conformance tests, and Verus and Lean proofs
- [DYNAMIC_SHARDING.md](DYNAMIC_SHARDING.md) — the ShardMap and range splits
- [MASTER_HA.md](MASTER_HA.md) — Master high availability
- [REPLICATION.md](REPLICATION.md) — replication
- [CHAOS_TEST.md](CHAOS_TEST.md) — chaos testing
- [test_scripts/NETWORK_PARTITION_TESTS.md](test_scripts/NETWORK_PARTITION_TESTS.md), [test_scripts/DYNAMIC_MEMBERSHIP_TESTS.md](test_scripts/DYNAMIC_MEMBERSHIP_TESTS.md) — network-partition and membership-change tests
- [docs/auth_v4_spec.md](docs/auth_v4_spec.md) — SigV4 authentication
- [docs/internal_tls.md](docs/internal_tls.md) — mutual TLS and roles inside the cluster
- [deploy/DEPLOYMENT.md](deploy/DEPLOYMENT.md) — deploying to Kubernetes with Helm
