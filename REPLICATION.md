# Replication and block maintenance

How the DFS stores copies of blocks, writes them, keeps them at the target count and reads them back. The Masters decide where blocks go; the ChunkServers store them and run the copy, move and delete commands the Masters send in heartbeat replies.

## Block placement

- A replicated block gets 3 copies, or one per live ChunkServer if there are fewer than 3. The factor is fixed (`DEFAULT_REPLICATION_FACTOR` in `dfs/metaserver/src/meta/blocks.rs`). A write needs at least 2 acknowledged copies to succeed (`master --min-write-replicas`, 1 to 3; use the same value on every Master).
- Each ChunkServer heartbeats every Master every 5 seconds. A Master considers a ChunkServer dead after 15 seconds without a heartbeat.
- `AllocateBlock` prefers servers with the most free space and takes one server per rack in each round, so copies spread across racks. Set a server's rack with `chunkserver --rack-id <rack>`; each server without a rack counts as its own rack.
- A file written with erasure coding (`dfs_cli put --ec-data K --ec-parity M`) gets one server per shard instead. Allocation fails if fewer than K+M ChunkServers are live.

## Write pipeline

```
Client --WriteBlock(next=[CS2,CS3])--> CS1 --ReplicateBlock(next=[CS3])--> CS2 --ReplicateBlock(next=[])--> CS3
```

1. The client sends the block, its BLAKE3 and the list of remaining servers to the first ChunkServer.
2. Each ChunkServer computes the block's BLAKE3, refuses it if it differs, creates the block on disk (blocks are write-once), forwards it to the next server and waits for that server's reply.
3. Each reply carries `replicas_written` and the BLAKE3 each server computed (`replica_blake3`), for this server and every server after it that wrote the block, and those servers' addresses (`downstream`). The first server's reply covers the whole pipeline, and the client checks every hash against its own.

4. At CompleteFile the client reports which servers acknowledged each block. The Master records only those as the block's locations.

A server that cannot be reached (within 3 seconds) or refuses the block is skipped, and the block still goes to the servers after it. With fewer than `--min-write-replicas` copies the write fails (`TOO_FEW_REPLICAS`) and nothing is published. With fewer than 3 it succeeds, the client logs `Block <id> written to N/3 replicas`, and the healer adds the missing copies about 25 seconds later. The minimum counts servers, not racks: if only one rack is live, all copies can be in it.

A server whose acknowledgement was lost keeps a copy the Master does not list. It takes space, and is not deleted with the block, unless the healer happens to choose that server for a new copy.

EC blocks are not pipelined: the client encodes the block and writes each shard to its own server in parallel. The write fails if any shard write fails.

## Integrity

See [docs/block_integrity.md](docs/block_integrity.md).

- Blocks are write-once: a ChunkServer refuses a write of a block id it holds. A Master's `REPLICATE` to a server that holds the block keeps a copy with the recorded BLAKE3 and replaces a corrupt one (see [docs/block_integrity.md](docs/block_integrity.md)).
- The Master records the BLAKE3 of every block (of every shard, for EC) at CompleteFile, and refuses a CompleteFile without them.
- Next to each block, a `<block_id>.b3` file holds its BLAKE3 and the chaining value of each 64 KiB group, so that a range can be verified against the block's hash.
- Reads are verified by the ChunkServer and again by the client, against the Master's hash. On a mismatch the client reads another replica and reports the bad copy; the ChunkServer reports it in its heartbeat, and the healer has it replaced from a replica with the recorded hash.
- A scrubber on each ChunkServer checks every block, by default 7 days after its previous pass ended and at most 10 MiB/s (`--scrub-interval-secs`, `--scrub-mib-per-sec`). It reports corrupt blocks to the Masters in the next heartbeat, whose healer has them replaced.
- Copies made for the healer, moves and EC conversions verify the source copy against the recorded hash before sending it.

## Epoch fencing

Every block write carries the Raft term of the Master leader that allocated it (`master_term`). A ChunkServer keeps the highest term it has seen, from requests and heartbeat replies. It rejects writes, replications and deletes with an older term or with no term, so a deposed leader cannot change blocks on a server that a newer leader has reached. The admission code (`dfs/chunkserver/src/epoch.rs` and `fence.rs`) is verified with Verus; [formal/README.md](formal/README.md) states what the proof covers. The Masters of today send one constant term, as the leaders of different ranges have no common order; late commands are told apart by the names of the copies (below).

## Re-replication

The Master's healer looks for blocks with copies on dead servers and schedules new copies:

- every `HEAL_INTERVAL_SECS` (default 30), and at once when a ChunkServer has died, a copy is reported bad or a write got fewer copies than 3;
- but not in the first `HEAL_SETTLE_SECS` (default 20) after it begins to lead a range, so that the ChunkServers have reported.

For a replicated block it tells a live holder to copy the block to a live server that does not hold it. If every live server is listed, as in a cluster of three, one whose copy is corrupt or gone gets a new copy in its place. For an EC block it tells a server to rebuild each missing shard from the others; this needs at least K live shards.

A new copy goes to a rack that has none, if there is one. Copies that gathered in fewer racks than they could be in, because the others were down, are moved apart by the same pass once the block has all its copies, while fewer than 1,000 copies are under way. The moves below never lower the number of racks a block is in, and leave a block alone while one of its servers is dead. This is modelled in `formal/tla/RackSpread.tla`.

A copy can disappear without its server dying: a disk is replaced, or files are lost. The leader therefore asks each ChunkServer which of the copies listed on it are gone (`CHECK`), when the server has started, when it becomes leader itself, and every `BLOCK_AUDIT_INTERVAL_SECS` (default 3600). Copies it believes to be bad are verified again. This is modelled in `formal/tla/BlockAudit.tla`.

A silent server may be well, and only not known to this Master. With `--survive-rack-loss` a new copy therefore takes the place of a silent one only if the copies on servers that the Master hears are in two racks; otherwise it is listed beside it (`formal/tla/HealRacks.tla`, `HealShards.tla`).

Copies, moves and deletions follow one protocol, modelled in `formal/tla/CopyNames.tla` and `MovingBlocks.tla`:

- The locations of a block have a version, which rises with each change. A copy made for version `v` has the name `v + 1`, which the ChunkServer keeps beside it.
- The target reports the copy in its next heartbeat, and the Master records it only if the version still is `v`.
- A deletion names the copy that it is for, and does nothing to another one. So it does not matter who sent a command, or when it arrives.
- A move (balancer or `move-block`) has the source's copy deleted only after the new location is recorded.

## Moving blocks

- **Balancer**: every 30 seconds, if the free space of the fullest and the emptiest ChunkServer differs by more than 100 MiB, the Master moves one replicated block from the fullest to the emptiest.
- **Manual**: `dfs_cli move-block <path> <block_id> <source> <target>` moves one copy. `dfs_cli inspect <path>` lists a file's blocks and their locations.

The balancer moves only replicated blocks; EC shards stay where they are.

## Cold tier and EC conversion

The Master leader scans its files every `TIERING_SCAN_INTERVAL_SECS` seconds (default 60):

1. A replicated file that has been read at least once, and not read for `COLD_THRESHOLD_SECS` (default 604800, 7 days), moves to the cold tier: its ChunkServers move the blocks to their `--cold-storage-dir`. A ChunkServer started without that flag keeps the blocks where they are and logs a warning; the Master records the file as cold either way.
2. A file that has been in the cold tier for more than `EC_THRESHOLD_SECS` (default 2592000, 30 days) is converted to erasure coding with `EC_DATA_SHARDS` data and `EC_PARITY_SHARDS` parity shards (default 6 and 3, which needs 9 live ChunkServers). A server holding the block encodes it and writes every shard under a new block id. Only then does the Master commit the change, and only if the file has not been overwritten in the meantime; after that the old replicas are deleted. This is modelled in `formal/tla/EcConvert.tla`.

These settings are environment variables of the `master` binary.

## Garbage collection

Blocks that no version lists any more (overwritten or deleted files, aborted writes, unused multipart parts) are recorded as garbage. The leader deletes a garbage block once it has been garbage for more than `GC_GRACE_SECS` (default 3600), so that readers holding the old metadata can finish. It checks every `GC_INTERVAL_SECS` (default 60). The same pass aborts writes, also parts of uploads, not completed within `STAGED_WRITE_TTL_SECS` (default 86400), and multipart uploads that were begun, and got their last part, more than `UPLOAD_TTL_SECS` ago (default 604800). This is modelled in `formal/tla/BlockGc.tla` and `formal/tla/UploadExpiry.tla`.

## Reads

- The client tries a block's locations in order and uses the first that answers.
- `ReadBlock` takes an `offset` and a `length` (0 means the rest of the block), so a range read fetches only the bytes it needs. The S3 gateway serves `Range` requests this way.
- Each ChunkServer keeps an LRU cache of whole blocks it has read; `BLOCK_CACHE_SIZE` sets its size in blocks (default 100). Partial reads do not use the cache.
- For an EC block the client fetches all shards in parallel and decodes the block if some are missing.

## Trying it

The default cluster has three Masters, four ChunkServers and an S3 gateway:

```bash
docker compose up -d --build
CLI="docker exec dfs-master1 /app/dfs_cli"

docker exec dfs-master1 sh -c 'echo hello > /tmp/hello.txt'
$CLI put /tmp/hello.txt /hello.txt
$CLI inspect /hello.txt             # three locations
docker compose stop chunkserver1
$CLI get /hello.txt /tmp/out.txt    # still readable
docker compose down -v
```

Docker tests for this document (run one at a time; containers have fixed names and ports):

| Script | Checks |
|--------|--------|
| `test_scripts/replica_healing_test.sh` | a stopped ChunkServer's copy is replaced on a live server; the file reads back |
| `test_scripts/move_block_test.sh` | a moved copy reaches the target and the source deletes its copy |
| `test_scripts/erasure_coding_test.sh` | EC writes, reads, and reads with one ChunkServer down |
| `test_scripts/ec_conversion_test.sh` | a cold file becomes EC, its old replicas are deleted, it reads back with a shard server down |
| `test_scripts/silent_rack_test.sh` | a Master that does not hear one rack leaves the copies there |
| `test_scripts/block_gc_test.sh` | blocks of overwritten, deleted and aborted writes are deleted; blocks of renamed files are kept |
| `test_scripts/chaos_test.sh` | reads succeed with one ChunkServer stopped |
