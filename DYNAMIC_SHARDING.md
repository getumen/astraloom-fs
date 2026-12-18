# Sharding and range splits

File metadata is partitioned by path into key ranges. Each range is served
by one shard, which is a Raft group of Masters. The Config Server (its own
Raft group) owns the ShardMap: which shard serves which range, and the
addresses of each shard's Masters. A split moves the upper part of a shard's
range to a standby shard while clients keep reading and writing.

## The ShardMap

The ShardMap is a sorted map from range start to shard. The first start is
`""`. A key belongs to the range with the greatest start that is `<=` the
key, so ranges are half-open: `[start, next start)`. For example, the
default cluster has two ranges:

| Start | Shard   | Range       |
|-------|---------|-------------|
| `""`  | shard-1 | `["", /m)`  |
| `/m`  | shard-2 | `[/m, end)` |

A key equal to a start, such as `/m`, belongs to the range that the start
opens, so `/m` is served by shard-2.

The initial layout is fixed when the cluster is created, with the Config
Server's `--initial-layout`:

```bash
config_server ... --initial-layout "=shard-1,/m=shard-2"
```

Each entry is `start=shard`. The Config Server commits the layout once every
shard it names has registered. After that, only splits change the ranges.

A shard whose Masters register but that the layout does not name is a
**standby**. It owns no range and serves no paths until a split moves a range
to it.

Without `--config-servers`, a Master runs alone: its shard owns every path.

## What a Master serves

Each Master group keeps the ranges it owns in its Raft state, next to the
files. It decides whether to serve a path from that state, not from its
cached copy of the ShardMap:

| The path is in           | Answer                                                     |
|--------------------------|------------------------------------------------------------|
| an owned range           | served                                                     |
| a range being moved      | `UNAVAILABLE` `RANGE_UNAVAILABLE`; the client retries      |
| a range of another shard | `OUT_OF_RANGE` `REDIRECT:<master>`; the client refreshes its map |

A write is checked again when Raft applies it. A write that was accepted
before its range was frozen but is applied after the freeze fails with
`RANGE_UNAVAILABLE`, and the client retries it. A write is never applied to a
range that the shard does not serve.

Until a Master has loaded its ranges (once, from the committed layout), it
answers every request with `RANGE_UNAVAILABLE`.

## The split protocol

`dfs_cli split <key>` asks the shard that owns `<key>` to move
`[<key>, end of its range)` to a standby shard. With `--auto-split`, a
Master starts the same split itself when a path prefix exceeds
`--split-threshold-rps`. Automatic splits are off by default.

1. **Begin (Config Server).** `BeginSplit` records a pending split, picks a
   standby shard as the target, and returns the split's id and range. A shard
   takes part in at most one pending split.
2. **Freeze (source shard).** The source commits `FreezeRange` through Raft.
   From then on it refuses writes in the range. The freeze is refused while
   an unfinished cross-shard transaction holds a path in the range.
3. **Transfer.** The source sends the range's files to the target in
   numbered chunks (`ReceiveRange`). The target commits each chunk through
   Raft. A repeated chunk is ignored, and chunk 0 restarts the transfer. The
   target refuses files outside the range.
4. **Decide (Config Server).** The source asks the Config Server to commit
   the split once the target holds the whole range, or to abort it if the
   transfer does not finish within 60 s. The first decision wins and is
   final. Committing changes the ShardMap: the range now maps to the target.
5. **Finish.** The source learns the decision (`GetSplit`) and commits
   `FinishOutgoingSplit`. On commit it drops the files and stops owning the
   range; on abort it serves the range again. The target commits
   `FinishIncomingSplit`. On commit it starts serving the range; on abort it
   drops what it received.

Each step is idempotent. The leaders of the source and the target drive the
steps again every second until they are done, so a split survives a Master
that crashes or loses leadership in the middle of it.

Clients see only retries. A request for the frozen range gets
`RANGE_UNAVAILABLE`, and the client refreshes its ShardMap and retries with
backoff. Once the split is committed, the source redirects the range's paths
to the target.

### What the model checks

`formal/tla/ShardSplit.tla` models moving one range with concurrent writes
and deletes, lost and repeated messages, and either decision. TLC checks
that at most one shard serves the range, that it has every acknowledged
write, and that no acknowledged write is lost (`NoLostWrite`). The model also
allows a bulk copy before the freeze; the Masters do not use it, and their
runs are the model's runs without it. Four broken variants must violate
`NoLostWrite`, and do:

- deleting the source's copy before copying it (the code before this design);
- catching up without a freeze;
- catching up without deletions;
- catching up from the last snapshot sent instead of the one the target took.

Run it with `./formal/run_local.sh`. See `formal/README.md` for what the
model leaves out.

## Configuration

| Process       | Flag                    | Meaning                                                   |
|---------------|-------------------------|-----------------------------------------------------------|
| Config Server | `--initial-layout`      | Range starts and their shards, e.g. `=shard-1,/m=shard-2` |
| Master        | `--shard-id`            | The shard this Master group serves                        |
| Master        | `--config-servers`      | Config Server addresses                                   |
| Master        | `--auto-split`          | Split automatically when a prefix is hot                  |
| Master        | `--split-threshold-rps` | Requests per second that make a prefix hot                |
| Master        | `--split-cooldown-secs` | Minimum time between automatic splits                     |

## Inspecting

```bash
# Config Server: shards, ranges and splits
curl -s --cacert certs/ca.crt https://localhost:8080/shards | jq

# Master: its view of the map, and the ranges it serves, moves and receives
curl -s --cacert certs/ca.crt https://localhost:8091/shards | jq .self
```

## Tests

- `test_scripts/shard_split_test.sh` splits shard-2 at `/t` while a client
  writes into the moving range. It checks that the ranges move, that every
  file reads back, and that each shard holds exactly the files of its range.
- `test_scripts/auto_sharding_split_test.sh`: hot load on `/hot/` makes the
  Master split there with `--auto-split`.
- `test_scripts/auto_scaling_test.sh`: without `--auto-split`, hot load does
  not split the shard.

## Limits

- A split moves a range to a standby shard. Merging ranges, and moving a
  range to a shard that already serves one, are not supported.
- Requests for the moving range wait until the split finishes. The transfer
  sends file metadata only, not blocks.
