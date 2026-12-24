# Master high availability

The metadata (files, block locations, uploads, the list of Masters) is split into ranges of paths. Each range is a Raft group with a replica on three Masters, and one Master process has replicas of many ranges over one RocksDB. A new cluster has one range; ranges split by size (`RANGE_SPLIT_BYTES`) and load, and small neighbours merge, without an operator.

- A range works while a majority of its replicas is up: with three Masters, one can be lost.
- Every Master serves every request, and hands each step to the leader of the range that it is about.
- A Master that is silent for `NODE_DEAD_SECS` (default 300) is replaced in its ranges by another one, if there are more than three. A Master that is added gets ranges by itself, in different racks (`--rack-id`) where it can.

## Running the Masters

Each Master needs an `--id` of its own, its Raft URL (`--raft-url`, the `https://` URL of its `--http-port` as the others reach it), the other first members in `--peers` (`ID=URL`, separated by commas), a `--storage-dir`, and the cluster CA and its certificate ([docs/internal_tls.md](docs/internal_tls.md)). `--advertise-addr` is its gRPC address for ChunkServers and clients. Three on one host:

```bash
bash test_scripts/generate_certs.sh
for i in 1 2 3; do
  peers=$(for j in 1 2 3; do [ $j != $i ] && printf '%s=https://127.0.0.1:1808%s,' $j $j; done)
  ./target/release/master --id $i \
    --addr 127.0.0.1:1505$i --advertise-addr 127.0.0.1:1505$i \
    --http-port 1808$i --raft-url https://127.0.0.1:1808$i --peers "${peers%,}" \
    --ca-cert certs/ca.crt --tls-cert certs/master.crt --tls-key certs/master.key \
    --storage-dir /tmp/masters/$i &
done
curl -s --cacert certs/ca.crt https://127.0.0.1:18081/raft/state | jq .ranges
```

All first members have to be up for the cluster to begin. Later any of them can start alone.

## Finding the Masters

ChunkServers (`--masters`), the S3 gateway and `dfs_cli` (`MASTERS`) are started with the addresses of some Masters. From any of them they learn the list of all, and they go on learning while they run: Masters can be added and replaced without restarting anything else. What the operator has to see to is that at least one of the addresses is, or will again be, the address of a Master, for a restart. A DNS name that leads to several Masters is fine.

## Changing the Masters

`dfs_cli` needs an admin certificate (`--ca-cert`, `--tls-cert`, `--tls-key`, or `DFS_CA_CERT`, `DFS_TLS_CERT`, `DFS_TLS_KEY`).

- **What there is:** `dfs_cli nodes`.
- **Add one:** start it with a new `--id`, `--new-node`, and some running Masters as `--peers`. From them it learns where the others are, and keeps that on its disk: the `--peers` of a Master need not be changed when others are replaced.
- **Take one away:** `dfs_cli drain <id>`, wait until `dfs_cli nodes` shows 0 ranges on it, stop it, and `dfs_cli forget <id>`.
- **One is lost for good:** start a new one with an id that was never used. When the lost one has been silent for `NODE_DEAD_SECS`, its ranges get a replica on the new one. Then `dfs_cli forget <id>`, so that nobody asks its address any more.
- **An id belongs to one disk.** A Master whose disk is empty is refused under an id that had another disk: it would have forgotten what it voted for and acknowledged.

With only two machines, see `--survive-rack-loss` and `--recover-alone` in `master --help`.

## Raft

- **Writes** are answered when a majority of the range has them on disk. One synced write of a Master covers all of its ranges.
- **Reads** are linearizable: the leader confirms with a majority that it still leads.
- **Members** change through joint consensus, one at a time; a new replica catches up before it votes.
- **Transport:** the Masters send each other HTTPS requests on `--http-port`, with mutual TLS, and accept them only from certificates with the role `master`.

[formal/README.md](formal/README.md) lists the models of these protocols and how they are tied to the code.

## Tests

| Script | What it checks |
|--------|----------------|
| `test_scripts/ranges_test.sh` | ranges split; histories stay linearizable while leaders are killed, paused and cut off; a lost Master is replaced |
| `test_scripts/merge_test.sh` | small ranges merge while clients work |
| `test_scripts/racks_test.sh` | replicas of a range are in different racks |
| `test_scripts/finding_masters_test.sh` | every first Master is replaced, and ChunkServers and the gateway find the new ones without a restart |
| `test_scripts/two_machines_test.sh` | one of two machines is lost with all its disks |
