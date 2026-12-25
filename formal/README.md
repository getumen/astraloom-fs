# Formal checks

These small checks do not prove the entire DFS correct.

How each check is tied to the code:

| Check | Tie to the code |
| :-- | :-- |
| Verus: read bounds, `epoch.rs`, `fence.rs` | verifies the Rust code itself |
| TLA+ `ObjectPut`, `EcConvert`, `BlockGc`, `BlockWrite`, `MovingBlocks`, `BlockAudit`, `RackSpread`, `HealRacks`, `HealShards` | a conformance test explores the model's actions on the real code of the Master (`dfs/metaserver/src/meta/*_conformance.rs`) and checks the model's invariants (see each section) |
| TLA+ `Raft` | a conformance test explores the model's actions on the Raft decision functions (`RaftCore`) of three nodes, checks the model's invariants, and reaches exactly as many states as TLC |
| TLA+ `KvPropose`, and the invariants of `Raft` on the driver | `multi::conformance` runs the driver of a range that `MultiRaft` runs, under every order of three members' messages, timers and requests, and checks the invariants; no state counts are compared (see its section) |
| TLA+ `DiskState` | a conformance test runs the model's steps on `RaftCore`, `RangeDisk` and RocksDB, cuts the write-ahead log for power failures, and reaches exactly as many states as TLC |
| Power failures of a ChunkServer | no model: `dfs/chunkserver/src/chunkserver/power_failure.rs` runs the server itself on every disk that a power failure can leave (see its section) |
| TLA+ `PreVote` | a conformance test runs the model's steps on three `RaftCore`s and reaches exactly as many states as TLC; the simulation of `MultiRaft` for the clock |
| TLA+ `RoundSync`, `RangeSplit`, `SplitSnapshots`, `SplitQuorum` | a seeded simulation of the driver on real databases, not exhaustive (see their sections) |
| TLA+ `RenameLock` | `meta::rename::conformance` (`dfs/metaserver/src/meta/rename/conformance.rs`) |
| TLA+ `RecoverAlone` | `one_of_two_members_goes_on_alone_with_everything` in the simulation, and `two_machines_test.sh`; not exhaustive |
| TLA+ `RangeMerge` | the simulation of `MultiRaft`, and `merge_test.sh`; not exhaustive |
| TLA+ `RaftRemoval`, `DiskId` | the simulation of `MultiRaft`, and `ranges_test.sh`; not exhaustive |
| TLA+ `CopyNames` | `meta::change::conformance` (`dfs/metaserver/src/meta/change/conformance.rs`), for the metadata's part; `copy_name.rs` has a test for the ChunkServer's |
| TLA+ `BucketClose` | `meta::bucket::conformance` (`dfs/metaserver/src/meta/bucket/conformance.rs`) |
| TLA+ `RequestRecord` | `meta::conformance` (`dfs/metaserver/src/meta/conformance.rs`) |
| TLA+ `RaftLiveness` | none: the model is kept in step with the code by hand, and sends entries in another way than `MultiRaft` (see its section) |
| Lean `Auth`, `Policy` | the Rust functions give for every input what the Lean functions give: by a test with all inputs, or, where these have no bound, by Verus about the Rust code (see its section) |
| TLA+ `Contacts` | `meta::contacts::conformance`: `dfs/metaserver/src/meta/contacts.rs`, and how a member that does not lead answers |
| TLA+ and Lean `MasterList` | `meta::placement::list_conformance` runs the model on the code of the Masters and of `dfs/common/src/masters.rs`; the rules of the reader give what the Lean functions give, for every input of a table |
| TLA+ `Epoch` | none: the model is an abstraction, kept in step with the code by hand |

Run them from the repository root. They use Verus release `0.2026.11.22.1ce6a59` TLA+ tools `v1.7.4` (Java required) and Lean `4.37.1`. Download the appropriate Verus archive from [the release](https://github.com/verus-lang/verus/releases/tag/release%2F0.2026.11.22.1ce6a59), install the Rust toolchain requested by Verus, and download `tla2tools.jar` from [the TLA+ release](https://github.com/tlaplus/tlaplus/releases/tag/v1.7.4).

Run all checks, including the expected counterexample, with:

```sh
VERUS=/path/to/verus LEAN=/path/to/lean TLA2TOOLS_JAR=/path/to/tla2tools.jar ./formal/check.sh
```

To run the checks without installing anything by hand (Linux x86_64; needs `curl`, `unzip`, `zstd` and `rustup`):

```sh
./formal/run_local.sh
```

`check.sh` also runs the conformance tests with their models' bounds (`CONFORMANCE_FULL=1 cargo test --release -p dfs-metaserver -p raftstore -p dfs-chunkserver --lib conformance`); `cargo test` runs them with smaller bounds.

It downloads the pinned Verus release, `tla2tools.jar`, Lean and a Temurin JRE, verifies them against the same SHA-256 digests, caches them in `~/.cache/dfs-formal` (override with `FORMAL_CACHE`), installs Rust 1.100.0 with rustup if needed, and runs `check.sh`.

## Verus: partial read arithmetic

```sh
/path/to/verus --no-external-by-default formal/verus/read_bounds.rs
```

The harness imports the production `read_length` function from `dfs/chunkserver/src/read_bounds.rs`, called by `read_block_async`. Verus verifies the function body for all `u64` inputs, including its assertions that the returned length is the minimum of the request and remaining bytes and that the end offset stays within the file size without overflow. The function returns `None` at or beyond EOF. Assertions remain active in the Rust build; no external specification or duplicate implementation is assumed. `--no-external-by-default` is necessary to verify ordinary Rust functions outside `verus!`.

This does not verify the caller, I/O, concurrent file changes, or the subsequent `as usize` conversion (which can truncate on narrower platforms). The assertions are checked only on the successful path; the rejection branch and caller integration are covered by Rust tests, not a Verus postcondition.

## Lean: who may do what in the S3 gateway

```sh
LEAN=/path/to/lean VERUS=/path/to/verus ./formal/lean/check.sh
```

`formal/lean/Auth.lean` has the functions of `dfs/common/src/auth/decide.rs`, and `Policy.lean` those of `pattern.rs`, with theorems about them for all inputs. Those of the Rust functions whose inputs have no bound are in `unbounded.rs` beside them. The proofs use no `sorry` and no axioms but the three of Lean's own logic, which the script checks.

`Auth.lean` proves:

- **What a key may do.** A key does nothing in a bucket for which it has no level; a key that reads changes nothing; a key that writes does not touch the bucket itself or its settings; a copy needs to read its source; an explicit denial by the bucket's policy wins over everything, but for the requests about the policy itself, without which a wrong policy could not be repaired; a session does only what its role allows. An administrator may do everything that no policy denies.
- **The same operation is authorized and run.** The gateway computes one `Operation` from the request, asks whether it is permitted, and runs that one, on the bucket and the key that it asked about (`runs_only_what_is_authorized`).
- **Who sent it.** After any requests by anybody, a request is taken for one of somebody exactly if its signature is the one that their secret gives (`authentic`), with the cache of signing keys that the gateway has. With a cache by the access key's id this is wrong, which is proved, too.
- **Which bucket a request is about.** With `S3_DOMAINS`, a host `<bucket>.<domain>` names the bucket: exactly the names that S3 allows, before one of the domains (`only_names_in_a_domain`), and each of them in each domain (`every_name_has_its_bucket`, if no domain is in another one, which `Hosts::new` checks). Such a request is the same as one with the bucket in the path, and is never one for the root, where a session is asked for without a signature (`the_host_names_the_bucket`). A host that is neither a domain nor in one is refused (`other_hosts_are_refused`).
- **What a signature is for.** Two requests with the same signed part are the same operation on the same bucket and key, because the host and every `x-amz-` header have to be signed. Without the host this is wrong, which is proved, too. A signature counts for the time it says, at most a week, and for a quarter of an hour if it says none; it is never from the future by more than that.

`Policy.lean` proves that a pattern stands for exactly the names it should (`bucket/*` for all the objects of the bucket, whatever characters are in their keys, and for no others), and that of the statements that apply one denial is enough, in any order.

The Rust functions give the same as the Lean functions for every input:

- **Where the inputs are finite**, `main` of each file prints a table of the answers for all of them (shapes of requests, operations, levels, denials), and the tests `..._proved_in_lean` compare it with the answers of the Rust functions (`cargo test` compares with a digest of it, and `check.sh` with what Lean prints). The verdict of a list of statements is a fold (`verdict_is_a_fold`), of which the table has every step.
- **Where they are not** (times, names of headers and buckets, hosts, patterns and texts), Verus proves about the Rust functions in `unbounded.rs`, which the gateway runs, that they give what their specs say, with nothing assumed (`--no-cheating`). `spec_to_lean.py` translates the specs to Lean, and `Unbounded.lean` proves that they are the functions of `Auth.lean` and `Policy.lean`. Verus checks as well that no sum overflows and that `glob` ends.

`check.sh` also changes the Lean functions in 27 ways and those of `unbounded.rs` in 16, and checks that a proof or the comparison fails.

Not proved:

- Verus, Lean, the Rust compiler and the translation of the specs (trusted), and that `str::chars` gives the characters of a name;
- that HMAC-SHA256 cannot be forged, and that the canonical request is built as AWS says (assumed; tested with the AWS CLI and boto3);
- how the gateway calls these functions (`auth_middleware.rs`, `request.rs`, `handlers.rs`): that it asks for each object of a bulk deletion, passes the right bucket, and has the cache by the secret, is code beside the model, tested by `test_scripts/run_iam_credential_test.sh`;
- that `place` and `names` in `decide.rs`, which put the verified `under` and `is_name` together, are those of `Auth.lean` for every host and path: the table has all short ones (30,000 lines in all);
- parsing: of the header `Host` (`hosts.rs`: the port, upper case, IP addresses), of other parts of requests, keys files, policies and their principals and conditions;
- OIDC, the encryption of session tokens, and TLS;
- that a handler does what its operation says.

## Verus: atomic epoch updates

```sh
/path/to/verus --crate-type=lib dfs/chunkserver/src/epoch.rs
```

Verus checks the production `Epoch::observe` implementation, not a separate model. Each atomic `fetch_max` preserves or increases the preceding value, records at least the supplied term, and returns the preceding value. Verus also proves the `classify` function used by the RPC admission path rejects exactly stale terms and the missing term 0 (Raft terms start at 1), reports newer terms as ahead (it has no outcome that raises the term), and accepts only the matching term. Its private atomic field can be changed only through this operation, so the per-operation property applies under concurrent callers. This relies on the trusted Verus atomic specification and Rust's atomic implementation. The verified `vstd` wrapper uses sequentially consistent ordering, stronger than the former relaxed ordering.

The production `Fence::admit_and_write` async function is verified by `cargo verus` using a small verification crate that imports the actual `epoch.rs` and `fence.rs` files. Verus verifies that the code calls the guarded submission only after `Fence::admit` returns a lease from this fence with a snapshot equal to the request term. A rejected request is either stale (term 0 or a term below its observed snapshot) or ahead (a term above it). Replacing admission with an unchecked lease makes verification fail.

A data RPC never raises the epoch. `WriteBlock` and `ReplicateBlock` may come from any client certificate, so a term above the known one is refused (`Refusal::Ahead`), not adopted; otherwise one request with term `u64::MAX` would fence off every leader, across restarts. Only `Fence::advance` raises the epoch, and it requires `from_master(term)`, an uninterpreted predicate that nothing in the proof establishes: verified code, the admission path included, cannot call it. Adding a call to `advance` in `admit` fails verification. The trusted caller is the heartbeat loop, which passes the term of a Master's successful heartbeat response (`observe_master_term`), which only a leader sends (see `ShardEpoch.tla`); that the term really comes from a Master rests on mutual TLS and the per-RPC role check (`Heartbeat` is callable only with a ChunkServer certificate, and its response comes from a server with a Master certificate), not on Verus. A request whose term is ahead makes the heartbeat loop run at once and waits up to `TERM_WAIT` (10 s) for the term (`Fence::wait_for`, `external_body`) before it is refused with the retryable `UNAVAILABLE`; unit tests check that such a write neither succeeds nor stores the term, that a forwarded `ReplicateBlock` does not either, and that the write succeeds once a heartbeat response brings the term. The proof does not establish termination.

`Lease::persist` is also verified to call the synchronous disk boundary while borrowing a held lease. Replacing the guarded call with `persist_unfenced` fails verification. Both RPCs call the verified `admit_and_write` path, but the RPC handlers themselves are not verified.

The **trusted boundary** includes the `external_body` implementations of Tokio lock acquisition and release, `Fence::submit`, and disk I/O. In particular, the proof assumes lock exclusion and a stable snapshot while a lease is held. `submit` compares the BLAKE3 the writer sent with the one computed of the data, moves the lease into `spawn_blocking`, and assumes that any disk mutation finishes under that lease even if the awaiting RPC is cancelled. The `fenced_attempt` and `completed_under` predicates express these assumptions but are uninterpreted; Verus does not prove the implementations satisfy them. That a block is created at most once (write-once: `persist_unfenced` links the block file to its name, which never replaces a file, unless the `DiskWrite` is a REPLICATE's `replace` of a copy that failed the recorded BLAKE3) is in this trusted boundary too, not proved; unit tests in `chunkserver.rs` check that a sealed block is never rewritten and that of concurrent writes of one id exactly one creates it. Regression tests exercise ordinary writes, replication, cancellation, and hash mismatches. The RPC handlers, filesystem, runtime cancellation semantics and full end-to-end temporal property remain outside the Verus proof. The fence also survives a restart: each shard has its own `Fence` managed by `ShardFences`, and `Fence::advance` writes the new term to `<storage>/.state/shards/<hex(shard_id)>.term` (a synced temporary file renamed over the old one, then the directory synced) under the write gate before the in-memory epoch moves, so no write is admitted under a term that is not on disk, and `Fence::open` starts the epoch from the stored term (a malformed file is an error, not term 0). A ChunkServer that cannot store the term aborts. These are `external_body` too; unit tests check that a reopened fence refuses the term it fenced off, and fail when the term is not stored.

Background recovery and EC writes do not use this gate. Persistence across restart, pipeline completion, cross-shard term semantics, and performance are outside this proof. Each shard has its own `Fence`, so the proof applies to each shard separately; that `ShardFences` hands a request the fence of its own shard, and never replaces a shard's fence, is not verified (see `ShardEpoch.tla` and the unit tests in `chunkserver.rs` and `shard_fences.rs`). Advancing a term waits for ongoing local disk writes.

To run just the production admission proof (Verus release and Rust 1.100.0 installed):

```sh
PATH=/path/to/verus-release:$PATH RUSTUP_TOOLCHAIN=1.100.0 \
  cargo verus verify --locked --manifest-path formal/verus/fence/Cargo.toml
```

## Power failures of a ChunkServer

```sh
CONFORMANCE_FULL=1 cargo test --release -p dfs-chunkserver --lib power_failure
```

The Verus proof trusts the disk, and the models take a copy that was acknowledged for one that stays. `dfs/chunkserver/src/chunkserver/power_failure.rs` checks this on the code. Every change to the storage directories goes through `dfs/chunkserver/src/disk.rs`, which tells the test of it. After each change the test makes every directory that a power failure could leave: changes to names that were not synced are there or missing in any combination, and data that was not synced is missing, cut, zeros or complete. It starts the real server on each, also when the repairs of that start are cut off by a second power failure, and checks that

- a block that was acknowledged is there, with its data, its hash file and its name (`copy_name.rs`);
- whatever copy is there is complete, or its own hashes show that it is not;
- the fence does not forget a term that it had taken;
- no temporary files, hash files or names are left that belong to nothing.

It runs every sequence of two operations (three with `CONFORMANCE_FULL=1`) of a write, a REPLICATE, a repair, a move to the cold tier, a DELETE and a new term, on one block, and one more operation after the process was killed at any point or the power failed. (`cargo test` has one sequence of three, too, with a copy in the cold directory and its name in the hot one.) With `CONFORMANCE_FULL=1` also each sync of a block directory fails once. At the end of each run the directory must be what the recorded changes make it, so a change that does not go through `disk.rs` is found.

Assumed: what was synced stays, and a rename is there entirely or not at all, also between two directories. Because of that, the test cannot tell whether `move_block_to_cold` syncs; a move acknowledges nothing. Not covered: requests at the same time, several blocks, a full disk, a process killed within one write of data, and the client and the Master.

A DELETE is not synced. After a power failure a deleted copy can be back, complete, and no one lists it; nothing removes it then.

## TLC: concurrent epoch updates

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -workers 1 -config formal/tla/Atomic.cfg formal/tla/Epoch.tla
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -workers 1 -config formal/tla/NonAtomic.cfg formal/tla/Epoch.tla
```

The first command should exit successfully. The second should exit nonzero with `Invariant Monotonic is violated`: this is an intentional regression demonstration. Both configurations explore two concurrent workers and terms 0, 1, and 2. The non-atomic configuration models the former `known_term` load/compare/store paths. The atomic configuration models the `fetch_max` update now used by the chunkserver heartbeat and RPC handlers. `high` tracks the highest value written, so `known = high` detects a decrease. The counterexample writes 2 and then 1 after both workers observed 0.

This is bounded model checking, not an unbounded proof or verification of Rust atomics, RPC handling, fencing decisions, restarts, or cross-shard term semantics. The model abstracts the Rust atomic operation rather than verifying its implementation. An operation admitted at an older term can still complete after a newer term is observed. This check does not prove end-to-end fencing or persistence across restarts.

## TLC: block copies of a file that is renamed

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/MovingBlocks.cfg formal/tla/MovingBlocks.tla
```

`MovingBlocks.tla` models the copies of one block while its file is renamed to a path in another range. The source is locked, the destination takes the file in as the lock has it, and the source is dropped; the destination can also refuse it. The leader of either range has copies made and records them. Copies have names (`CopyNames.tla`), which rests on the versions of the locations being one history: this model shows that they are when the file moves. TLC checks `Held` (every server listed where the file is, or in the lock that hands it over, holds a copy that no DELETE on its way removes) for four servers and three copies in 13,034 distinct states. Two variants must violate it:

- `MovingBlocks-RecordWhileLocked.cfg`: a copy is recorded at the source while the file is locked, and the one that it replaces is deleted.
- `MovingBlocks-Unnamed.cfg`: a DELETE removes whatever copy is there, also one that the destination has listed since.

Not modelled: lost commands and reports, commands that are repeated (`CopyNames.tla` has them), dead servers, and several blocks.

**Conformance with the code.** `meta::moving_conformance` runs `Change::Copied` and the steps of `rename.rs` on the metadata of both paths, and must reach the same number of states. It fails if a copy is recorded while the file is locked, or in any version of the locations.

## TLC: finding and replacing lost copies

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/BlockAudit.cfg formal/tla/BlockAudit.tla
```

`BlockAudit.tla` models one block with three listed copies that can vanish, on four servers or on three. An audit asks listed servers whether they hold the block and has copies the Master believes bad verified; answers can be old when they are recorded. The healer replaces a bad copy on a free server or, if there is none, in place; one copy is under way at a time, and can be lost. A DELETE is only for the copy that has its name. With at most three lost copies, never the last one, TLC checks `Readable`, `NoDeleteOfListed` and the liveness property `HealsForGood`: in the end every listed server holds the block, three are listed, and it stays so. `BlockAudit.cfg` (four servers) has 9,816 distinct states, `BlockAudit-Three.cfg` 2,933. Each variant must fail:

- `BlockAudit-NoAudit.cfg`: nothing asks the servers what they hold, as in the former code. `HealsForGood` fails.
- `BlockAudit-NoInPlace.cfg`: the healer copies to unlisted servers only, as the former code did. `HealsForGood` fails with three servers.
- `BlockAudit-NoRecheck.cfg`: a copy once believed bad stays so. An old answer can mark a good copy, and if the others are lost, nothing is left to heal from. `HealsForGood` fails.
- `BlockAudit-Unnamed.cfg`: a DELETE removes whatever copy is there. `NoDeleteOfListed` fails: a server whose old copy is to be deleted gets a new one first.

The liveness assumes that every step that stays possible is taken in the end, and that a copy which keeps being tried is in the end read from a server that has the block. Not modelled: dead servers, racks (`RackSpread.tla`, `HealRacks.tla`), erasure-coded blocks, whose shards are not repaired in place, and a server that keeps losing copies.

**Conformance with the code.** `meta::audit_conformance` runs `audit_copies`, `mark_bad`, `mark_good`, `heal_under_replicated_blocks`, `take_pending_copy`, `Change::Copied` and `copied`, and must reach TLC's numbers of states for both configurations. From every state it checks that a few rounds of all steps make the block whole. It tries the listed copies in every order, because the healer goes through them in order while the model takes any. `cargo test` allows two lost copies (688 and 540 states). The ChunkServer's side has unit tests; `test_scripts/replica_healing_test.sh` empties and corrupts a real server's disk in a cluster of three.

## TLC: copies in different racks

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/RackSpread.cfg formal/tla/RackSpread.tla
```

`RackSpread.tla` models which servers hold a block, with five servers in three racks that die (three times at most) and return, a healer, and moves for balance between any two servers. TLC checks, in 368 distinct states, `HealsApart` (a new copy goes at once to a rack without one, if there is such a rack) and the liveness property `StaysApart`: once servers stop dying and returning, there are three copies in as many racks as there are, for good. Each variant must fail:

- `RackSpread-BlindHeal.cfg`: the healer ignores racks. `HealsApart` fails.
- `RackSpread-NoRespread.cfg`: copies that gathered in one rack while the others were down are left there. `StaysApart` fails.
- `RackSpread-BlindMoves.cfg`: moves ignore racks. `StaysApart` fails.

A copy is one step here; its protocol is in `CopyNames.tla` and `BlockAudit.tla`. Not modelled: how many copies the healer schedules at a time, free space, and erasure-coded blocks (`HealShards.tla`).

**Conformance with the code.** `meta::spread_conformance` runs `heal_under_replicated_blocks`, `schedule_move` and `Change::Copied` with every server having the most free space in turn, and the locations in every order, so that the code makes every choice the model has, and must reach the same 368 states. Its first version found that a dead server counted as a rack of its own, which allowed moves that put two copies in one rack; the model knew the rack and did not show it. A block with a dead holder is now not moved, in both.

## TLC: object PUT

`formal/tla/ObjectPut.tla` models PUTs of one object key by concurrent writers with S3 and GCS semantics. A writer stages its data where readers cannot see it, then commits. The commit is one Raft command: it checks the writer's precondition against the current version and installs the new version with its metadata (ETag, user metadata, SSE keys) in the same step. The preconditions are none (a plain PUT), absent (`If-None-Match: *`, GCS `ifGenerationMatch=0`) and match (`If-Match`, GCS `ifGenerationMatch=<generation>`). Deletes remove the current version.

Invariants: readers see the data and the metadata of the same version (`Consistent`); once a PUT has succeeded, the object is missing only after a delete (`NoSpuriousAbsence`); the precondition of every successful conditional PUT held when the PUT took effect (`PreconditionsHold`); and a writer that retries its successful commit, as a client does when the reply is lost, is told it succeeded, whatever happened to the object since (`RetriesSucceed`). `ObjectPut.cfg` checks two writers and one delete (530 distinct states, about 1 s). Each broken variant must violate the invariant named:

- `ObjectPut-deleteThenCreate.cfg` (`Consistent`): the S3 gateway before this design, which overwrote an object by deleting it, creating it again and then writing its metadata to a separate `.meta` file;
- `ObjectPut-checkAtStage.cfg` (`PreconditionsHold`): the precondition is checked when the writer starts, not when it commits;
- `ObjectPut-noRecord.cfg` (`RetriesSucceed`): a retry succeeds only if its version is still current, as the code did before it recorded recent commits. Another writer's commit in between made the retry report a failure although the first attempt had succeeded.

The commit is `publish` in `dfs/metaserver/src/meta.rs`: `Op::Complete` (PUT and CopyObject) and `Op::Compose` (CompleteMultipartUpload) both reach it. A compose commits a version made of several sealed staged writes; in the model it is one commit like any other.

**Conformance with the code.** `meta::put_conformance` runs the model against the code. For the configuration of `ObjectPut.cfg` (two writers, one delete), it enumerates every interleaving of the model's actions, and evaluates each one as the leader of the path's range does: Stage is Create and Allocate, Commit is Complete, Delete is Delete. A Retry sends the same request again, and then another one for the same write, as S3 allows. After every step the test checks the four invariants on the stored state; a retry must report success and change neither the object nor the staged writes. It asserts that overwrites, refused creates, refused commits and retries after another writer's commit all occur, so it cannot pass vacuously. It fails if `publish` ignores the precondition (`PreconditionsHold`), or if publications are not recorded (`RetriesSucceed`).

Where the code and the model differ:

- Create also checks the precondition, to fail early. The model has no such step. The early check only ends writes, and the commit checks again.
- `If-Match` compares ETags, and an S3 ETag is the content's MD5, so two versions with the same content are indistinguishable. The model's match compares versions; the conformance test runs it both as `etag_match`, giving each write its own ETag, and as `generation_match` (GCS `ifGenerationMatch`, the gateway's `x-goog-if-generation-match`), which compares versions as the model does. Amazon S3 has the ETag limit.

Not modelled: block allocation and replication, compose, multiple keys, locks, and leader changes. How long an answer is kept is in `RequestRecord.tla`.

## TLC: what a write records of its copies

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/BlockWrite.cfg formal/tla/BlockWrite.tla
```

`BlockWrite.tla` models one replicated block written to three servers. Each server stores and acknowledges its copy, stores it but the acknowledgement is lost, or does not store it and is skipped. The Master publishes the write with the acknowledged servers as its locations, or refuses it with fewer than two. TLC checks `LocationsHeld` (every listed server holds the block, which `CopyNames.tla` assumes of its initial state) and `Durable` (a published block has two copies) in 67 distinct states. Each variant must fail:

- `BlockWrite-RecordAllocated.cfg`: the Master lists every server the block was allocated to, as the former code did. `LocationsHeld` fails.
- `BlockWrite-OneCopy.cfg`: one acknowledged copy is enough. `Durable` fails.

Not modelled: racks, losing a copy after it was acknowledged, the healer, and removing the copies whose acknowledgement was lost.

**Conformance with the code.** `meta::write_conformance` completes each outcome of the pipeline with the Master's code: the CompleteFile handler's `check_min_replicas`, then `Op::Complete`. It must reach TLC's 67 states. The pipeline there is the model's. The ChunkServers' pipeline runs in `a_write_names_only_servers_that_hold_the_block` (`chunkserver.rs`), with all 27 combinations of the model's three outcomes for the three servers after the first. A lost acknowledgement can hide the ones behind it, which the model allows: they then count as lost too.

## TLC: evaluating a request before proposing it

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/KvPropose.cfg formal/tla/KvPropose.tla
```

The leader of a range evaluates a request against its applied state and proposes the resulting writes. `KvPropose.tla` models read-modify-writes of one key over leader changes: a new leader keeps the committed entries, may keep or lose the others, and may have applied less than is committed. TLC checks `NoLostUpdate` (every committed request saw the committed one before it) for three requests and three terms in 2,893 distinct states. Each variant must violate it:

- `KvPropose-NoLatch.cfg`: requests on one key are evaluated side by side.
- `KvPropose-ReleaseEarly.cfg`: a request releases its latch once its entry is proposed, not once it is applied.
- `KvPropose-NoWait.cfg`: a new leader evaluates before it has applied the first entry of its own term.
- `KvPropose-StaleTerm.cfg`: a request evaluated in one term is proposed in a later one, by a node that lost its leadership and won it again. The first version of the model dropped such requests without saying that the code must.

Not modelled: range epochs, requests on several keys, and exactly-once execution of retried requests (`RequestRecord.tla`).

**Conformance with the code.** `dfs/raftstore/src/multi/conformance.rs` runs the product's driver of a range: the functions of `multi.rs` that `MultiRaft::step` runs for one range (`receive`, `read`, `propose`, `advance` and `apply`), on three members with their disks in memory. In any order: a message arrives or is lost, an election timer fires, a heartbeat is due, a leader finds that it heard from no majority, a node restarts from its disk, and a request reads at the leader, under the latch of its key as `kv::update` holds it, and proposes what it read plus one. It checks one leader per term, that the nodes agree on every committed entry, that a leader holds what was committed before its term, `NoLostUpdate`, that a read sees all that was committed before it, and that an answered update is committed. These are invariants of `Raft.tla` and of this model; the states are not those of either, as the driver asks with a PreVote first and a step is a whole round, so no numbers of states are compared.

- In `formal/check.sh`, every order with two terms, two requests, two nodes that campaign (the nodes are alike) and two messages on their way: about 9.3 million states (the number varies a little, as the order of peers does), about 16 minutes in a release build on four cores. With a restart, or a third term, there are too many states to keep in 15 GB: only the random orders have those.
- 1,000 orders picked at random in `cargo test` and 10,000 in `check.sh`, of 200 steps, with up to eight terms, twelve requests, two restarts and six messages on their way. `SEEDS=FIRST..END` runs others.

The random orders fail if a batch may be proposed in another term than it was read in, if a read's index can be below the leader's NoOp, if a read does not wait for a majority to confirm it (10,000 orders; 1,000 do not find it), or if a leader that steps down keeps its proposals and answers them later.

Not run here: `kv::update` itself (unit tests in `kv.rs` run it), splits, merges, changes of members and the snapshots sent for them (the simulation below), compaction on a real database (`range_disk/conformance.rs`), and time: every timer can fire at any moment.

## TLC: a replica's state on disk

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/DiskState.cfg formal/tla/DiskState.tla
```

`DiskState.tla` models one replica that keeps its state on disk beside its Raft log, over power failures. The log's writes are synced; applying an entry is not, and a failure loses any suffix of the unsynced writes. TLC checks `AppliedOnce` (the state is exactly the entries up to the applied index) and `NothingMissing` (the entries after it are still in the log) for four entries and two failures in 200 distinct states. Each variant must fail:

- `DiskState-TwoWrites.cfg`: the applied index is written after the changes. `AppliedOnce` fails.
- `DiskState-TwoDatabases.cfg`: the Raft log has a database of its own, so that cutting it can be durable before the state is. `NothingMissing` fails.
- `DiskState-InstallInTwo.cfg`: a leader's snapshot moves the log's start before the state is replaced. `NothingMissing` fails.

Not modelled: other replicas (`Raft.tla`, which is unchanged: a snapshot is still the state at the entry the log was cut at), and a disk that loses or changes synced data.

**Conformance with the code.** `dfs/raftstore/src/range_disk/conformance.rs` runs a follower's `RaftCore` on `RangeDisk` and a real RocksDB, and reaches the same 200 states. A power failure is a copy of the database's files with the write-ahead log cut after some of the unsynced writes, or inside the last one. It checks every result of every step, also when it leads to a known state, and that a snapshot to send is the state at the cut. It fails if the applied index is a write of its own, if installing takes two writes, if applying bypasses the write-ahead log, or if the live state is sent as the snapshot.

## TLC and simulation: many Raft groups in one round

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/RoundSync.cfg formal/tla/RoundSync.tla
```

`Raft.tla` takes for granted that what a node tells others is on its disk. `MultiRaft` (`dfs/raftstore/src/multi.rs`) runs many groups on one database and makes one synced write per round for all of them, so this has to be shown. `RoundSync.tla` models it for three groups over two power failures: every group decides, one write stores the decisions, then the messages leave. TLC checks `PromisesKept` in 33,264 distinct states. `RoundSync-SendEarly.cfg` (messages leave before the write) and `RoundSync-LeaveOut.cfg` (the write leaves out a group) must violate it.

**Simulation of the code.** `dfs/raftstore/src/multi/simulation.rs` runs three nodes with three ranges each on real databases, with a clock, a network and faults that come from a seed: messages are lost, repeated and reordered, nodes are cut off for longer than an election, clocks jump, and a power failure cuts the write-ahead log at any byte after the last sync. After every step it checks that replicas agree on every committed entry for good, that a range has one leader per term, that each state is what its entries make it, that no answered update is lost, and that reads are not stale. At the end every range must make progress again and its replicas must be equal. `cargo test` runs 40 seeds, `formal/check.sh` 2,000. It fails if nothing is synced before sending, if a batch can be proposed in another term than it was evaluated in, if reads are not confirmed by a majority, if an entry is skipped, and if messages are not sent again. The first versions missed three of these: they had too many faults for an election to happen while something waited.

Unlike the conformance tests, a simulation is not exhaustive: it can miss a bug.

The simulation leaves out the thread, the clock and the HTTP transport of `multi/node.rs`. `three_nodes_over_http_serve_split_and_restart` runs them on this machine: counters over a split and two restarts, without network faults.

## TLC and simulation: splitting a range

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/RangeSplit.cfg formal/tla/RangeSplit.tla
```

A split is an entry in the range's log; a replica that applies it makes its replica of the new range from the keys that are there. Three small models cover what can go wrong with replicas that are behind:

- `RangeSplit.tla` follows one key that moves to the new range, over the logs of both ranges and snapshots of either. TLC checks `NoLostUpdate`, `OneOwner` (a key belongs to at most one replica on a node), `RightState`, and `AllCreated` (every node gets its replica of the new range) in 4,221 distinct states. Variants that must fail: `-NoVersion` (a write evaluated before the split is applied after it), `-Overlap` (a snapshot makes the new range's replica beside an old one that has its keys), `-NoCreate` (only the split entry makes it).
- `SplitSnapshots.tla` has two splits in a row and one node that is behind. TLC checks `CatchesUp` in 37 distinct states. `-Old` must fail: a snapshot from before the second split overlaps the range that split made, and is refused for ever.
- `SplitQuorum.tla` has the majorities. A replica that installs a snapshot from after a split jumps over it and loses its copy of the moved keys. TLC checks `OnAMajority` (once a split is committed, a majority has the new range's replica, or the entry that makes it) in 51,992 distinct states. `-Jump` (a snapshot is installed at once) and `-LastOnly` (it names only the last split) must fail. `-Removed` has a node that is removed and deletes its replica, in 31,460 states; it can be in the majority of an earlier split, so `-Delete` (it deletes the replica at once) must fail.

**How the last two came about.** `RangeSplit.tla` passed, and so did 40 seeds of the simulation. With 2,000 seeds, ranges were left on one node of three. The model had one split, and took the new range's log for committed without asking on how many nodes it is.

**The code** runs in the simulation of the section above, which splits ranges all the while and compares every replica with a model of the ranges in the test. It fails for each variant above that the code can have, and if a restart forgets ranges that splits made. That the split is one write is tested by cutting the write-ahead log at every byte of it (`a_split_is_there_entirely_or_not_at_all`): the simulation did not hit that. There is no exhaustive conformance test of the split.

Not modelled: merges, membership changes, and ChunkServers, whose fence of the new range starts at its first term.

## TLC: answers and generations beside a path

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/RequestRecord.cfg formal/tla/RequestRecord.tla
```

The answer to a request is kept beside the path it is about. It goes once the floor of the range, a replicated number that only rises, has reached the stamp of the request; an attempt that is not above the floor and has no answer is refused. The generation of a deleted file goes in the same way, and a new generation is above the floor. `RequestRecord.tla` models two puts and a delete of one path whose attempts arrive however late and repeatedly, while the floor rises, also between an evaluation and its entry, and the path moves to another range. Stamps, clocks and floors are arbitrary, so no clock is trusted. TLC checks `AppliedOnce` and `OwnGeneration` (no two versions have the same generation) in 63,412 distinct states. Each variant must fail:

- `RequestRecord-NoRecord.cfg`: attempts are executed as they come. `AppliedOnce` fails.
- `RequestRecord-LeftBehind.cfg`: the records do not move with the path. `AppliedOnce` fails.
- `RequestRecord-NoFloor.cfg`: attempts below the floor are executed. `AppliedOnce` fails.
- `RequestRecord-FloorLeftBehind.cfg`: the new range starts with floor 0. `AppliedOnce` fails.
- `RequestRecord-DropAbove.cfg`: records above the floor are dropped. `AppliedOnce` fails.
- `RequestRecord-NoTombstone.cfg`: nothing is kept of a deleted file. `OwnGeneration` fails.
- `RequestRecord-BelowFloor.cfg`: a new generation may be below the floor. `OwnGeneration` fails.

Not modelled: that a refused client learns the floor and goes on above it, and merging ranges, where the higher floor must win. The code is `dfs/metaserver/src/meta.rs`. `meta::conformance` runs it on an in-memory store through every reachable state and must reach the same number. That replicas agree on the floor and both ranges of a split have it is checked by the simulation of `MultiRaft`.

## TLC: renaming between two ranges

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/RenameLock.cfg formal/tla/RenameLock.tla
```

A rename locks its source, is decided by one write at the destination, and then ends at the source. `RenameLock.tla` models two renames, of one source or (`-Opposite`) in opposite directions, with a put and a delete of their paths. Every step can come again and late, and records go by the floors of `RequestRecord.tla`. TLC checks that no file is lost (`NothingLost`), comes back (`NothingBack`) or shows at both paths (`OnePlace`), that it is placed once, that the client has one answer and it is true, that a rename is refused only if there was a file at its destination (`Refusals`), and that a lock does not stay (`Unlocks`, with fairness of the last two steps), in 11,252 and 31,125 distinct states. `RenameLock-Refuses.cfg`, in which a file that another rename holds counts without asking whether that one is decided, must fail with `Refusals`. Each variant must fail:

- `RenameLock-NoLock.cfg`: other changes ignore the lock. `NothingBack` fails.
- `RenameLock-DropDecision.cfg`: a decision goes although the source is locked. `OnePlace` fails.
- `RenameLock-NoFloor.cfg`: a late step at the destination is executed although its record is gone. `NothingBack` fails.
- `RenameLock-DeleteFirst.cfg`: the source is deleted before the decision. `NothingLost` fails.

Not modelled: generations, moves of the paths between ranges, the locations of the blocks (`MovingBlocks.tla`), and a listing, which can show a file at both paths while the source is locked. `meta::rename::conformance` runs the steps of `dfs/metaserver/src/meta/rename.rs` and must reach the same numbers of states. It checks the invariants, and that the two steps end a lock found in any state, in place of the liveness property.

## TLC: deleting a bucket over many ranges

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/BucketClose.cfg formal/tla/BucketClose.tla
```

Every step is about one path, so nothing sees a whole bucket at once: a deletion marks the bucket as closing, visits each path, and ends; a writer asks whether the bucket is open after it has staged its write. `BucketClose.tla` models two writers and two deleters, which join each other's deletions, act late on what they found, and start again. TLC checks that a deleted bucket has no objects (`NoOrphans`) and that a deletion ends (`Ends`) in 21,499 distinct states. Each variant must fail with `NoOrphans`:

- `BucketClose-CheckFirst.cfg`: a writer asks before it stages its write.
- `BucketClose-KeepStaged.cfg`: a visit does not abort staged writes.
- `BucketClose-NoIds.cfg`: a deletion ends another one.

Not modelled: a listing that goes from range to range while they split (a test on real ranges covers one split), and a rename to a path of the bucket, which asks nothing. `meta::bucket::conformance` runs the steps of `dfs/metaserver/src/meta/bucket.rs` and must reach the same number of states. It checks that a new deletion can end the one that it finds in any state, in place of the liveness property.

## TLC: copies with names

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/CopyNames.cfg formal/tla/CopyNames.tla
```

A block changes its leader when a Master is lost, its range is split or its file renamed, and a command of the former one can come late. So the locations of a block have a version, a copy has the version it was made for as its name, and a DELETE is for a name. `CopyNames.tla` lets every command that could ever have been sent arrive at any time, and again. TLC checks that every listed server holds a copy that no DELETE is for (`Held`), for three servers and three changes, in 11,128 distinct states. Each variant must fail:

- `CopyNames-AnyCopy.cfg`: a DELETE removes whatever copy is there.
- `CopyNames-LastName.cfg`: a late command gives a copy a lower name.
- `CopyNames-AnyVersion.cfg`: a report is recorded in any version.

Not modelled: copies that vanish or go bad, and EC shards. `meta::change::conformance` runs `Change::Copied` (`dfs/metaserver/src/meta/change.rs`), which records copies and says which one to delete, through every reachable state and must reach the same number. The rules of the ChunkServer (never a lower name, delete only by name) are written in that test; the ChunkServer's own (`copy_name.rs`) are tested for every name by `a_copy_keeps_the_highest_name_and_is_deleted_by_it`.

## TLC: deleting a replica, and an empty disk

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers auto -config formal/tla/RaftRemoval.cfg formal/tla/RaftRemoval.tla
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/DiskId.cfg formal/tla/DiskId.tla
```

A voter that has lost its log and its vote can undo what is committed. `RaftRemoval.tla` adds to `Raft.tla` that a replica is deleted when the committed configuration in its log does not have it. It starts with three servers of which one was just removed, and allows one more change: that server is added again, or another one is removed too. A node that does not know that it was removed is told so by any other. The invariants of Raft must hold, and what is committed must be on a majority of the members (`OnAMajority`), in 18,072,139 distinct states. The code deletes in fewer cases than the model: it waits for silence, and a node that is not a member by its own log asks the leader first, as it may have become one without knowing. That is for liveness, which the model does not check. The starting state is written by hand, so `RaftRemoval-Start.cfg` has to reach it from Raft's own start. It could not be reached twice: in the first version, and when leaders stopped telling a removed node by its log. Variants:

- `RaftRemoval-AsFirst.cfg`: a deleted replica comes back, empty, with the members that the range had at first. Two leaders in one term.
- `RaftRemoval-Votes.cfg`: a node without a replica votes. Two leaders in one term.
- `RaftRemoval-Earlier.cfg`: a node believes that it was removed although its log has made it a member again since. A committed entry is left on a minority.

Without `OnAMajority`, TLC found nothing wrong with the last one in all its 31,102,489 states (from the former start): a node without a replica does not vote, so no leader lacks the entry, but one more lost disk could lose it.

That the configuration must be committed (`Committed`) is a rule of the code for which there is no counterexample yet. With `Committed = FALSE`, the first 10,123,903 states had none; that run was not finished, and began with a removed node that knew.

The code (`is_removed`, `open` and `meet_unknown` in `multi.rs`) is tested by the simulation of `MultiRaft`, which changes members all the while; there is no exhaustive conformance test.

`RangeMerge.tla` models merging a range into its left neighbour: the right range is frozen, every member has to have the freeze, and then an entry of the left log takes it in. TLC checks `NothingLost` (each node takes in every write that was answered) `OneOwner` (what is merged takes no writes of its own) and `NoOldReads` (it answers no reads once a node has taken it in) for three nodes, two writes and two attempts, in 22,822 distinct states. A majority that has the freeze is not enough (`-Majority`), giving up has to be in the left log before the thaw (`-ThawFirst`), and the left range has to remember which attempt it gave up (`-Forgets`); raising its version, the first design, lets a merge that is proposed after that through. A frozen range must refuse reads, too (`-Reads`): its leader can still have a majority when the left range has new values. The first version of the model had no reads; writing the code showed it. The simulation did not find this one in 400 seeds, so only the model covers it. Changes of members are not modelled: the design keeps them out. Nor are nodes that lack one of the two ranges, or that were told of the merge first; the simulation has those.

`RecoverAlone.tla` models the last of two members, which goes on alone when the other is lost for good. TLC checks `NothingLost` (it has everything that was answered) in 596 distinct states. It must not if a majority was possible without it (`-Three`), it has to take its whole log and not only what it knows to be committed (`-Known`), and only one may do it (`-Both`); the code cannot prevent the last. Elections and changes of members are not modelled.

`DiskId.tla` models a node whose disk is empty, which cannot tell whether it is new or has lost another disk. All first members have to write down the number of its disk before it takes part. TLC checks `Remembers` (no node takes part under an id whose votes it has forgotten) for three nodes that lose two disks, in 29,174 distinct states. The answers of a majority are not enough (`DiskId-Majority.cfg`), and the numbers must be durable (`DiskId-Forgets.cfg`). `DiskId-Begins.cfg` shows that a new cluster can begin. **The model found two holes in the code as it was first written:** a node with a new disk took part if it was the first one up after a power failure, or if it had lost its disk before it was in the list of nodes. The code is `meet_all` in `meta/server.rs` and `MultiRaft::meet`; that the numbers survive a power failure is tested, the rest only by `ranges_test.sh`.

## TLC and Lean: finding the Masters

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/MasterList.cfg formal/tla/MasterList.tla
```

`MasterList.tla` and `formal/lean/MasterList.lean` say how ChunkServers and clients find the Masters.

**Conformance with the code.** The reader's rules (which list it keeps, and whom it asks) are in `dfs/common/src/masters.rs`. A test compares them with the functions of `MasterList.lean` for every input of a table, as for `Auth.lean`. `meta::placement::list_conformance` runs the model's steps on these and on the code of the Masters (`placement.rs`), and must reach as many states as TLC. Not covered: the connections themselves, and how often a reader asks.

The Masters keep a list of themselves in the metadata, with a number that rises with every change. Each writes itself in and keeps a copy; ChunkServers and clients (readers) take a copy with a higher number from any answer, and ask all Masters of their list and all their seeds, the addresses they were started with. In the model Masters are cut off from the others but still answer, stop, come back at another address, lose their disk, come later, and are forgotten by an operator. TLC checks, for three Masters, one reader and two faults, in 54,239 distinct states:

- `OneList`: lists with the same number are the same;
- `NeverBack`: a reader's list never becomes an older one;
- `Remembers`: no Master takes part under an id that had another disk;
- `Learns`: a reader that can find some Master that is not cut off, from its list or its seeds, in the end knows all of these and where they are.

It also passed with three faults (381,478 states) and with two readers and one fault (19,554 states), which `check.sh` does not run.

What the variants show:

- `MasterList-First.cfg`: a reader asks only the first Master that answers. It can be one that is cut off, and the list stays old: `Learns` fails.
- `MasterList-SeedsOnce.cfg`: a reader that has a list does not ask its seeds any more. All Masters of its list can be cut off: `Learns` fails.
- `MasterList-StaysOut.cfg`: a Master that was forgotten, but was only cut off, does not write itself in again. `Learns` fails.
- `MasterList-Latest.cfg`: a reader takes whatever list comes last. `NeverBack` fails.
- `MasterList-SameNumber.cfg`: to forget a Master does not change the number. `OneList` fails.
- `MasterList-DropRecord.cfg`: to forget a Master deletes its record. `Remembers` fails: it comes back under its id with an empty disk.
- `MasterList-Lost.cfg`: not a broken variant, but what the design needs. A reader loses the cluster (`NeverLost` fails) if all Masters of its list and all its seeds are replaced while it hears nothing.

Not modelled: time, so neither how long a reader is behind nor when a Master counts as silent; the Raft group that has the list, which is one copy here (`Raft.tla`), and how a Master that is up reaches it (`Contacts.tla`). `Learns` is only about runs in which operators stop forgetting and Masters stop coming back at some time; faults are limited in number.

`Contacts.tla` is how the Masters find each other, which has to work before any of them can read the list. A Master is started with the URLs of some others. In the model two Masters begin the cluster, and two come later that know only the first one; they become members of the range that has the list, take the places of the others, are elected, and stop and start up to three times. TLC checks, in 34,851 distinct states:

- `OneKnows`: of two Masters that take part, at least one knows the URL of the other;
- `Meets`: if a majority of the members runs, one of them in the end leads and serves the list;
- `TakesPart`: a Master that runs, and knows a member that the leader hears, in the end reaches the leader.

`meta::contacts::conformance` explores the same states with the code, and checks the same. Not covered: how often nodes send, and URLs that change, which `--peers` has to give.

- `Contacts-Alone.cfg`: a new Master takes part without having read the list. `OneKnows` fails.
- `Contacts-Forgets.cfg`: what a Master learnt is lost when it stops. `OneKnows` fails.
- `Contacts-Silent.cfg`: messages do not say where their sender is, so nobody can answer a newer node. A liveness property fails.
- `Contacts-Unnamed.cfg`: a member that does not lead does not say where the leader is. A liveness property fails.

`HealRacks.tla` is the rule of the same document for a Master that does not hear all ChunkServers: a new copy takes the place of one that is not heard of only if the copies that are, with the new one, are in two racks. TLC checks for five servers in two racks, any set of them heard, and one server lost, in 4,032 distinct states, that no step of the healer brings copies from two racks into one (`StaysInTwo`), that every block still gets enough copies (`Heals`), and that they get into two racks again if the silent server never returns (`Spreads`). `HealRacks-Replaces.cfg` is without the rule, and fails in one step. `HealRacks-Gathered.cfg` leaves a block alone that has three copies in one rack: `Spreads` fails. `HealRacks-Unnoticed.cfg` shows the limit: the leader counts on a server that was lost and that it has not missed yet. Not modelled: moves for balance, which only happen while all servers of the block are heard.

`HealShards.tla` is the same for a block of two data and two parity shards in two racks, which cannot be listed beside each other. TLC checks that they outlive a rack after each step (`StaysApart`), that a rack that was replaced is filled again (`FillsRack`), and that a leader that once heard the lost servers repairs whatever can be read (`Repairs`): in 4,374 distinct states with four servers in one rack, and in 6,561 with three in each (`HealShards-Spares.cfg`). Variants: a new shard always takes the place (`-Replaces`, `StaysApart` fails), the shards with the new one have to outlive a rack (`-All`, `FillsRack` fails), and the racks of lost servers are not remembered (`-Forgets`, `Repairs` fails). A leader that never heard them, when one shard in each rack is lost for good, waits for ever: that is not excluded.

`dfs/metaserver/src/meta/heal_conformance.rs` checks the healer against both, with the function that records a copy: from every set of locations that the code reaches and any servers heard, each of its steps is one of the model, it does nothing only where the model has nothing to do, and it reaches as many states as TLC.

## TLC: converting cold blocks to erasure coding

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/EcConvert.cfg formal/tla/EcConvert.tla
```

`EcConvert.tla` models converting the replicated block of a cold object into an EC block while the object is overwritten. The leader schedules an `ENCODE_EC`: a server holding the block, which may be faulty (its shards do not decode to the block), encodes it and writes one shard to each server under a new block id, then reports. If the leader still tracks the encode, it sends a `VERIFY_EC` to another server, which reads the shards and reports whether they decode to the block. The leader takes a passing verdict if it still tracks the encode, and proposes the change; a failing one deletes the shards. The change is a request that can be evaluated any number of times, because its answer can be lost. It replaces the block only if the version and the block are still current, and may be refused even then, as a rename can hold the object. The same write makes the block that no version has then, the old one or the new one, garbage, and records the answer, which is all that a later evaluation gives. Encodes not verified in time expire and their shards are deleted. Commands and reports can be lost. With three servers, EC(2,1), two encodes and two versions, TLC checks for the current version and for old ones, which are kept, `Current` (it reads as itself), `Readable` (a replica, or K shards, of its block exist) and `Intact` (an EC block is not a faulty encoder's: with `Readable`, the last copy of the data is never deleted) in 850,801 distinct states. An encode that reported before writing every shard would fail the verification, which needs all shards, so the former `EcConvert-EarlyReport.cfg` variant no longer fails and was removed. Each variant must fail:

- `EcConvert-Unguarded.cfg`: the commit replaces the block of whatever version is current, as the former `ConvertToEc` did. `Current` fails: an overwrite between the scan and the commit is replaced by the old version.
- `EcConvert-KeepTracked.cfg`: an accepted encode stays tracked, so it can still expire and delete the shards after the commit. `Readable` fails.
- `EcConvert-NoVerify.cfg`: the verifier passes any shards, as when the leader recorded the encoder's own report. `Intact` fails: a faulty encoder's shards replace the replicas.
- `EcConvert-NoRecord.cfg`: the answer is not recorded, and a repetition that finds nothing to replace counts as a refusal, as with the former `Change::Encoded`. `Readable` fails: the shards that the version consists of are deleted.
- `EcConvert-AsksCurrent.cfg`: the answer is not recorded, but a repetition is no refusal if the current version has the shards. `Readable` fails: a repetition can take the shards that a refused one gave up. An old version that has the shards would lose them, too.

The former code changed the metadata to EC shards that nothing had written; the model has no step that does that.

**Conformance with the code.** `meta::encode_conformance` runs the model's actions on the Master's code: `schedule_ec_encode`, `encode_reported`, `take_verified_encode`, `expire_pending_encodes`, the step of the keeper with `Op::Encode`, evaluated any number of times and also while a rename holds the file, with versions published by Create, Allocate and Complete. The ChunkServers are the model's, a faulty encoder and the verifier included. `check.sh` runs it with the model's bounds, which takes long (millions of states); `cargo test` allows one encode. It asserts that conversions, refused conversions, rejected encodes, expiries, overwrites during an encode, repetitions and old versions that were converted all occur, and that the Master never sends the VERIFY_EC to the encoder. Broken variants of the code it catches, each with one encode:

- the change without the check of the version and of the block: `Current`;
- the answer to the change is not recorded, also if a repetition looks whether the current version has the shards: `Readable`;
- an expired encode stays tracked, and its late report counts: `Readable`;
- `take_verified_encode` ignores the verdict, as when the encoder's own report sufficed: `Intact`.

The ChunkServer's `encode_to_ec` (report only when every shard is written) is the model's `Report`, and its `verify_ec_encode` the model's `Check`; the test does not run them (unit tests in `chunkserver.rs` do). `test_scripts/ec_conversion_test.sh` runs the whole conversion in the Docker cluster.

## TLC: deleting the blocks of discarded versions

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/BlockGc.cfg formal/tla/BlockGc.tla
```

`BlockGc.tla` models the garbage collector, with two paths that may be in different ranges. A write stages a new block. Publishing a write, or composing two (a multipart completion), replaces the version of the path, and deleting drops it; that version is kept for a while as an old one, and can be restored. Once it is forgotten, its blocks are garbage since it was replaced, because nobody can have fetched it later. The blocks of an aborted write are garbage at once. A rename locks the source, places its version at the destination, and drops it at the source without garbage, because the blocks moved; the source can be neither read nor changed in between. Readers fetch a version's blocks and read them within G ticks, and garbage is deleted when it is older than that. With three blocks, G = 2 and 4 ticks, TLC checks `Listed` (every block that a version, also an old one, or a staged write lists is stored) and `ReadsComplete` (every block being read is stored) in 4,799,536 distinct states. Each variant must fail:

- `BlockGc-NoGrace.cfg`: garbage is deleted at once. `ReadsComplete` fails.
- `BlockGc-GcRenameSource.cfg`: the rename's source is recorded as garbage. `Listed` fails at the destination.
- `BlockGc-DropKept.cfg`: a composed version's own blocks are recorded as garbage. `Listed` fails.
- `BlockGc-ReadSource.cfg`: the source of an unfinished rename can be read; the destination may meanwhile be deleted and collected. `ReadsComplete` fails.

A first version of the model deleted garbage after exactly G ticks; TLC found a read of G ticks that lost its block, and the code now waits for more than the grace period.

**Conformance with the code.** `meta::garbage_conformance` runs the model's actions on the metadata: Create and Allocate, Complete, Seal and Compose, Abort, Delete, Restore, `Step::Forget`, `Step::Get`, the steps of a rename, what `sweep::look` says may be collected, and `Change::Collected`. It must reach as many states as TLC, with a grace period of 1 tick and 2 ticks of time: 336,182 in `check.sh`, and 7,753 with two blocks in `cargo test`. Broken variants of the code it catches: no grace period, a rename that records its source as garbage, a composed version whose own blocks are garbage, and a read of a locked source.

`test_scripts/block_gc_test.sh` checks in the Docker cluster, through the S3 gateway, that the blocks of an overwritten object, a deleted object and an aborted multipart upload are deleted, that those of a renamed file are kept, that a write whose client was killed is aborted after `STAGED_WRITE_TTL_SECS` and its blocks deleted (an aborted write is the model's `Abort`), and that an abandoned upload goes after `UPLOAD_TTL_SECS`, while one that gets parts stays (`UploadExpiry.tla`); a build that records the rename's source as garbage fails it.

Not modelled: a copy the healer or balancer makes after a block became garbage is not recorded and stays on its server; ChunkServers do not report blocks the Master does not know.

## TLC: aborting uploads that nobody goes on with

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/UploadExpiry.cfg formal/tla/UploadExpiry.tla
```

`UploadExpiry.tla` models one multipart upload with two parts and the sweep that aborts what is left behind: a part that was not finished within S ticks, by itself, and the upload with all its writes, if it was begun and got its last part more than U ticks ago. The sweep looks first and aborts later, when more parts may have come. With S = 1 and U = 2, TLC checks in 4,334 distinct states `Whole` (while an upload is open, every part is there that the client was told of), `Spared` (an upload expires only if it got nothing for more than U ticks) and the liveness property `Reclaimed` (whatever clients leave is gone in the end). Each variant must fail:

- `UploadExpiry-Trusts.cfg`: the sweep aborts what it planned without looking at the times again. `Spared` fails.
- `UploadExpiry-Alone.cfg`: finished parts are aborted by themselves, like other writes. `Whole` fails.
- `UploadExpiry-FromBegin.cfg`: the age counts from the beginning of the upload. `Spared` fails.
- `UploadExpiry-ByGateway.cfg`: a finished part has the time of the gateway, whose clock is behind. `Spared` fails.
- `UploadExpiry-Spares.cfg`: uploads are never aborted, as before. `Reclaimed` fails.

**Conformance with the code.** `meta::expiry_conformance` runs the model's actions on the metadata: Create, Allocate, Seal, Compose and Abort for the client, `sweep::look` for what is planned, and `Step::AbortOld` for each planned step, in any order. It must reach TLC's 4,334 states. It also checks that a completion finds every part that the client was told of, that the blocks of aborted writes are garbage, and that from every state sweeps leave nothing once the time has passed.

Not modelled: several sweeps at once, and Masters whose clocks differ. The limits are times by the clock of the leader of the range, so a leader whose clock is ahead by days can abort an upload too early. A part that takes longer than `UPLOAD_TTL_SECS` from its beginning, while nothing else comes, is aborted with its upload.

## TLC: Raft elections, replication, commitment, linearizable reads, membership changes and snapshots

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers auto -config formal/tla/Raft.cfg formal/tla/Raft.tla
```

`formal/tla/Raft.tla` models the Raft of `dfs/raftstore/src/raft.rs` as the code does it, for three servers: elections (a timeout makes a member a candidate of the next term, at any time: PreVote only holds this back, and what it is for is in `PreVote.tla` below; a server takes a higher term from a refused PreVote, `LearnTerm`; a vote is granted once per term, to a candidate whose log is at least as up to date; a majority of the candidate's configuration makes a leader, which appends a NoOp of its term), TimeoutNow (a TimeoutNow of the receiver's term from another voter of its configuration makes a voter that is not the leader a candidate of the next term at once, asking for votes as a leadership transfer; any other is refused), client requests, AppendEntries (the leader sends the entries after `nextIndex - 1`: all of them, or, with `PartialAppends`, any prefix of them, none included, as the code's heartbeats and requests built earlier carry; the follower checks the previous entry, cuts its log at the first entry that is missing or has another term, appends the rest, and moves its commit index up to `min(leaderCommit, prev + number of entries)`: only the entries the request covers are known to match the leader's), replies (`nextIndex`/`matchIndex` raised, never lowered by a reply that crossed a later one, or one step back; a refusal carries the follower's commit index, which raises `matchIndex`, and `nextIndex` never goes below it + 1), check-quorum (a leader that has not heard from a majority of its configuration within an election timeout steps down and keeps its term; the model has no time, so a leader whose configuration it alone is not a majority of may do so at any time, unless `QuorumStepDown` is false, as in `RaftRead.cfg`, whose states and the conformance test's memory it would more than double), the leader's commit rule (the highest index stored on a majority, if its entry is of the current term), and crashes: a restarted node keeps its persisted term, vote, log and snapshot, takes its configuration from them, and starts over as a follower with nothing committed beyond its snapshot. Messages can be lost, reordered and repeated. A server applies what it commits in the same step, so the model's commit index is also the applied index. The header of `Raft.tla` maps each action to the function it models.

Membership changes, one server at a time with joint consensus, as the code does them. A server's configuration is that of the last configuration entry in its log, committed or not, or its snapshot's (the Raft dissertation's rule): it changes when such an entry is appended or received, and falls back when the entry is cut or replaced by a snapshot. A leader starts a change only once its last configuration entry is committed. It adds a server as a non-voting member (it gets entries and is not counted), appends C-old,new with it once it has acknowledged the leader's commit index in `CatchUpRounds` successful rounds (or drops it: the catch-up timeout), removes a member by appending C-old,new without it, and appends C-new once C-old,new is committed. A joint configuration needs a majority of both halves for votes and commits. A leader elected in a joint configuration finishes the change; a leader that steps down drops its change; a leader not in C-new steps down once C-new is committed (applied). A server outside `InitMembers` is started to join (`--join`): its configuration has no members until a configuration entry in its log or snapshot names it, so it neither campaigns nor counts itself before it is added, after an abandoned add, or while it catches up.

Snapshots: a server compacts its log up to its applied index into a snapshot holding its state machine and the configuration as of that index, written in one batch with the deletion of the entries it replaces. A leader sends its stored snapshot to a peer whose `nextIndex` is in it; a refusal at the first entry after the snapshot sets `nextIndex` to the snapshot's last index, so a peer that lacks it gets the snapshot. A follower refuses a request whose previous entry is below its own snapshot; its commit index in the refusal, at or past that snapshot, moves the leader's `nextIndex` past it (without it, a leader with no snapshot whose `nextIndex` fell below the follower's, by two refusals of one previous entry, was refused for ever). A follower installs a snapshot newer than its own: if it holds the snapshot's last entry it keeps the entries after it, and keeps its state machine if it applied past the snapshot; otherwise the snapshot replaces its log and state machine. Its configuration is then that of the entries it kept, or the snapshot's. The leader takes the reply as the peer's progress.

Linearizable reads (ReadIndex): a leader registers a read at index `max(commit index, index of its NoOp)` and starts a new read round; AppendEntries carry the leader's round and replies echo it. A successful reply of the leader's term acks the leader's reads of that term whose round is not above the reply's. A read is confirmed when its acks form a majority (of both halves of a joint configuration) of the leader's configuration at that moment, and stays confirmed if the configuration changes later (`PendingRead::ack` latches `confirmed`). A confirmed read is served once the node's applied index reaches it, whatever the node's role by then; a leader that is a majority alone serves it when it registers it. A leader that steps down fails its reads and a restart loses them.

Invariants: one leader per term (`ElectionSafety`), across every mix of old, new and joint configurations; two logs with an entry of the same index and term are equal up to it, as far as both still hold entries (`LogMatching`); a leader of a term at or after the term an entry was committed in holds the entry or a snapshot past it (`LeaderCompleteness`); no two servers ever commit, and so apply, different entries at an index (`StateMachineSafety`); a served read's index is at least every index committed, by any server, before the read was registered (`ReadFresh`); a snapshot's last entry was committed, so a snapshot never holds an uncommitted entry (`SnapshotCommitted`); every state machine holds exactly the entries its server applied (`SnapshotData`, a ghost flag cleared by installing a state that does not match its index); a server replicates to every member of its configuration (`PeersCoverConfig`); a server's configuration is that of the last configuration entry in its log, or its snapshot's (`ConfigFromLog`: true by construction in the model, it checks the code); a snapshot's configuration is that of the last configuration entry committed up to its last index (`SnapshotConfigCommitted`); a leader in a joint configuration is finishing the change, so it will append C-new (`LeaderFinishesChange`). Committed entries, elections and served reads are ghost variables, so the invariants also cover entries whose committing servers have since crashed or compacted them.

Bounds, with three servers except `RaftTwoChanges` (distinct states; times with every core of an 8-core machine). `PartialAppends` (AppendEntries carrying any prefix of the entries after `prev`, heartbeats included) is on in the `Small` configs only: it multiplies the states by up to three, and the larger configs would leave their time and memory budget.

| Config | Bounds | States |
| :-- | :-- | --: |
| `RaftSmall.cfg` | two terms, logs of one entry, `PartialAppends` | 268,028 |
| `Raft.cfg` | three terms, logs of one entry, one crash | 3,586,339 (29 min on three shared cores) |
| `RaftReadSmall.cfg` | one term, logs of one entry, one read, `PartialAppends` | 92,022 |
| `RaftRead.cfg` | two terms, logs of two entries, one read, no check-quorum | 4,174,063 (42 min on three shared cores) |
| `RaftMembershipSmall.cfg` | s1 and s2 the members, s3 to join; one server added or removed, two terms, logs of three entries, one message in flight, `PartialAppends` | 56,888 |
| `RaftMembership.cfg` | `RaftMembershipSmall` with logs of four entries, one snapshot and one crash | 677,208 |
| `RaftReadMembership.cfg` | `RaftMembershipSmall` with one read | 328,483 (under a minute, 5.5 GB) |
| `RaftMembershipOneTerm.cfg` | s1 and s2 the members, s3 to join; one server added or removed, one term, logs of three entries | 28,828 |
| `RaftSnapshotSmall.cfg` | one term, logs of one entry, one snapshot, `PartialAppends` | 39,758 |
| `RaftSnapshot.cfg` | two terms, logs of one entry, one snapshot | 463,492 |
| `RaftRequests.cfg` (not in `check.sh`) | three terms, logs of two entries, one client request, no check-quorum | 12,675,955 (36 min on three shared cores) |
| `RaftTwoChanges.cfg` (`RaftTwoChanges.tla`) | four servers, two changes in a row along a scenario (below), three terms, logs of seven entries, one crash, one client request | 103 |

`RaftTwoChanges.tla` extends `Raft.tla` with a scenario in phases, each a goal and the steps that may reach it; TLC explores every interleaving of them, and a phase whose goal is reached hands over to the next. s1 to s3 are the members and s4 joins. s2 leads term 1, adds s4 and removes s1, each configuration entry committed by s1, s2 and s4, while s3 hears nothing. s2 crashes, restarts with nothing committed, wins term 2 with s4, and gives s3 its whole log before it commits anything: s3 stores every configuration entry and commits none. s2 then commits a client request with s4, and s3 campaigns. The two changes in a row are what exhaustive bounds cannot reach (a second change needs logs of six entries and a fourth server); the scenario is the one an independent review found against the code.

Every other config has no client request, and those with three terms have logs of one entry, so an entry of an earlier term replicated and committed under a later leader (the dissertation's Figure 3.7) is reached only by `RaftRequests.cfg`. It is the smallest config with three voters, a request and three terms: three voters need two messages in flight (an election sends two RequestVotes) and the request needs a log of two entries after the NoOp's. It passes, and fails `LeaderCompleteness` in 11,264 states with `CheckLogOnVote` false. It takes far longer than the budget of a config in `check.sh`, so it is run by hand when the commit rule, the NoOp or the vote changes. With two members instead (s3 never added), the same bounds take 67,647 states and 6 s, but a majority of two is both members, so no committed entry can be lost: `CheckLogOnVote` false, `CommitToPrefix` false and a leader without a NoOp committing old entries all pass, and such a config proves nothing about these rules.

Two messages are in flight at most, one in `RaftMembershipSmall.cfg` and `RaftMembership.cfg`. Each variant breaks the code in one place and must violate the invariant named:

- `Raft-NoPersistVote.cfg` (`ElectionSafety`): the vote is lost in a crash. A node votes for one candidate, restarts, and votes for another in the same term.
- `Raft-NoLogCheck.cfg` (`LeaderCompleteness`): a vote ignores how up to date the candidate's log is. A node with an empty log is elected after an entry was committed.
- `Raft-OldTermCommit.cfg` (`LeaderCompleteness`): a new leader appends no NoOp and commits entries of earlier terms by counting replicas (Figure 8 of the Raft paper). It needs four terms and two client requests: TLC finds it after about 3 million states, in about 4 minutes.
- `Raft-ReadAtCommit.cfg` (`ReadFresh`): a read's index is the leader's commit index, as the code had it before. A new leader's commit index lags behind the entries the previous leader committed until it commits an entry of its own term: the leader of term 1 commits its NoOp at index 1, the leader of term 2 registers a read at its commit index 0, is confirmed, and serves the read without the entry at 1.
- `Raft-ReadOldAcks.cfg` (`ReadFresh`): any successful reply of the leader's term confirms a read, including one to a request the leader built before the read, as the code had it before. A follower replies to a heartbeat of the leader of term 1; the leader of term 2 then commits its NoOp at index 2; the deposed leader, unaware, registers a read at index 1, and the delayed reply confirms it. It serves the read without the entry at 2.
- `Raft-CommitPastPrefix.cfg` (`StateMachineSafety`, four terms, logs of two entries, `PartialAppends`): a follower commits up to `min(leaderCommit, last index)`, as the code did before, so a heartbeat commits entries it does not cover. s1 leads term 1 and appends its NoOp alone; s3 leads term 2 with s2's vote, appends its NoOp, has s2 store it and commits it; its first heartbeat to s1 (prev 0, no entries, commit 1), sent while the AppendEntries is still in flight as the code does, makes s1 commit its own entry 1 of term 1. TLC finds it in about 95,000 states. `PartialAppends` is what lets the model send that heartbeat: with whole suffixes only, TLC finds no violation of the old rule in 15 minutes at these bounds. The bounds are too large for TLC to finish either way; the fixed rule is checked exhaustively by the `Small` configs.
- `Raft-LiveSnapshot.cfg` (`SnapshotData`): a leader sends its live state machine as its snapshot, as the code did before. The leader compacts at index 1, commits index 2, and sends a peer a state holding entry 2 labelled index 1; the peer then applies entry 2 a second time.
- `RaftSnapshot-DropSuffix.cfg` (`LeaderCompleteness`): installing a snapshot discards the whole log, as the code did before. A follower's acknowledgement of entry 2 is in flight when the leader, which compacted at 1, sends it the snapshot; the leader commits entry 2 on the acknowledgement, the follower installs the snapshot and drops entry 2, and is elected in term 2 without it.
- `RaftSnapshot-NoConfig.cfg` (`SnapshotConfigCommitted`): snapshots do not carry the configuration, as before. The leader compacts past C-old,new and a lagging follower installs the snapshot with the configuration of its previous one.
- `RaftMembership-NoResume.cfg` (`LeaderFinishesChange`): a leader elected with C-old,new as its last configuration entry does not take the change over, and never appends C-new.
- `RaftJoin-Voter.cfg` (`ElectionSafety`, four servers): a server started to join is a voter of its command-line peers and itself, as the code did before (`JoinNotVoter` false), and its command line names only s1. s4 and s1 elect s4 while s2 and s3 elect s2 in the same term.
- `RaftAdd-CliPeers.cfg` (`PeersCoverConfig`): a restarted server's peers are its command-line peers, as before. After s3 is added, a restarted s1 does not replicate to s3.
- `RaftTwoChanges-ApplyConfig.cfg` (`LeaderCompleteness`, `RaftTwoChanges.tla`): a configuration takes effect when its entry is applied, as the code did before (`LogConfig` false). In the last phase s3, having applied nothing, still counts the initial members s1 to s3; s1, removed but holding an older log, votes for it, and s3 leads term 3 without the request committed in term 2. With the configuration of its log, s3 counts s2, s3 and s4, both of which hold the request, and is never elected.
- `RaftTwoChanges-Reach.cfg` (`BeforeLastPhase`): `RaftTwoChanges.cfg` reaches its last phase, so its pass is not a scenario cut short.

The code has both guards against the `Raft-OldTermCommit.cfg` bug. The commit rule alone is the Raft paper's. The NoOp alone is enough as well: every reply a leader accepts in its term covers its NoOp, so the index it commits is never of an earlier term. With the bounds of `Raft-OldTermCommit.cfg` and only `CommitCurrentTermOnly` false, TLC explores 3,678,791 states without a violation.

**Conformance with the code.** The decisions are in `RaftCore` (`dfs/raftstore/src/raft.rs`): `start_pre_vote`, `handle_pre_vote_reply`, `start_election`, `handle_request_vote`, `handle_vote_reply` (and `become_leader`), `append_commands`, `replication_for`, `handle_append_entries`, `handle_append_reply`, `advance_commit`, `handle_timeout_now`, `check_quorum` and `step_down`; for membership `begin_add`, `abandon_add`, `promote_if_caught_up`, `begin_remove`, `finalize_if_committed`, `apply_membership` and `update_peer_tracking`; for snapshots `compact`, `snapshot_args`, `handle_install_snapshot` and `handle_install_snapshot_reply`. They change only the core's state and write the term, vote, log and snapshot (with its configuration) through a `RaftStore` (RocksDB in production) before returning. `RaftNode` runs them on its event loop and does the rest: RPCs, timers, the state machine, client replies and ReadIndex. `dfs/metaserver/src/raft_conformance.rs` gives three `RaftCore`s in-memory stores and runs the model's actions on them; a restart is `RaftNode::load_state` from the store and `RaftCore::new`, which takes the configuration of the log or the snapshot, as `RaftNode::new` does. Each node applies what it commits after every step as `RaftNode::apply_logs` does (configuration entries through `apply_membership`); its state machine is the set of indexes it applied, which `compact` stores as the snapshot's data and installing a snapshot restores. Reads are `RaftCore::register_read`, and `PendingRead::ack` and `PendingRead::ready` run where `RaftNode` runs them. The exploration is split among threads a level at a time. It explores every reachable state breadth-first with the model's symmetry and bounds, checks the model's invariants on the real states, plus `Durable`: booting a node from its store gives back its term, vote, snapshot (with its configuration), log and configuration, which the model assumes of a restart. It also asserts that it reaches exactly as many distinct states as TLC does: `RaftSmall`, `RaftReadSmall`, `RaftMembershipSmall` and `RaftSnapshotSmall` in `cargo test` (about 30 s in a debug build), and `Raft`, `RaftRead`, `RaftReadMembership`, `RaftMembership`, `RaftMembershipOneTerm` and `RaftSnapshot` under `check.sh` (about 15 minutes in a release build on 8 cores; the whole of `run_local.sh` peaks at 27 GB). `RAFT_CONFORMANCE=<config name>` runs one of them. An action the code takes and the model does not, or the reverse, changes the count. Broken variants of the code it catches (the counts were measured when each was added; later changes to the model, such as the refusal carrying the commit index, moved the totals since):

- `handle_request_vote` does not persist the vote: `Durable` fails after one vote. Without the `Durable` check, with one term and one crash, `ElectionSafety` fails: a node votes, restarts and votes for another candidate of the same term.
- `handle_request_vote` ignores `log_is_up_to_date`: `LeaderCompleteness` fails (a node with only its own NoOp of term 2 is elected after the NoOp of term 1 was committed).
- `handle_append_entries` keeps a conflicting entry instead of cutting the log there: `StateMachineSafety` fails (two different entries committed at index 1).
- `register_read` uses the commit index as the read's index (the code before this check): `ReadFresh` fails, a read served at index 0 misses index 1 (20 steps: node 1 commits its NoOp with node 3; node 3 is elected in term 2, registers a read, and node 1's reply confirms it).
- `PendingRead::ack` ignores the round (the code before this check): `ReadFresh` fails, a read served at index 1 misses index 2 (27 steps: node 3 is elected in term 2 and commits its NoOp at index 2 with node 2; node 1, still leader of term 1, registers a read, and node 2's reply to a heartbeat node 1 sent before the read confirms it).
- `handle_append_entries` does not take the configuration of the entries it stores (`refresh_config`; the code before this check took it when applying them): `ConfigFromLog` fails in `RaftMembershipSmall` (9 steps).
- `become_leader` resumes a change with C-old,new's index unknown (0, the code before this check), so it appends C-new before C-old,new is committed: `RaftMembership` reaches 665,908 states instead of 660,913.
- `handle_install_snapshot` does not take the snapshot's configuration: `Durable` fails in `RaftMembership` (16 steps: node 3 installs a snapshot past C-new, and the configuration it keeps in memory is not the one a restart takes from its snapshot).
- `compact` stores the current configuration, not the one as of the snapshot's last index: `SnapshotConfigCommitted` fails in `RaftMembership` (11 steps: node 1 compacts at 1 with C-old,new, appended at 2, as the snapshot's configuration).
- `handle_install_snapshot` discards the whole log (the code before this check): `RaftMembership` reaches 653,183 states instead of 660,913.
- `handle_append_reply` stops decrementing `nextIndex` at the first entry after the snapshot (the code before this check): `RaftMembership` reaches 656,166 states instead of 660,913 (a peer that lacks the snapshot's last entry never gets the snapshot).
- A leader commits its own entries at once only when it has no peers (the code before this check). Before check-quorum was modelled, `RaftMembershipSmall` reached 4,949 states instead of 4,942 on that code; with it, both `RaftMembershipSmall` and `RaftMembership` reach as many states as TLC, so the conformance test no longer tells them apart. A leader that is the only voter of its configuration (after C-new removes the other member, or with a server being added as a non-voting peer) does not commit its NoOp, its client requests or its configuration entries until a reply arrives, and none comes. The unit test `test_the_only_voter_commits_while_a_server_catches_up` fails on that code.
- `check_quorum` sets the role to follower without `step_down`, so the former leader keeps its change, its non-voting peers and its reads: `RaftMembershipSmall` reached 14,791 states instead of 12,455, and `RaftReadSmall` 65,589 instead of 61,867 (before `PartialAppends`).
- `handle_install_snapshot` deletes the stored entries only up to the snapshot's last index (the code before this check): with the bounds of `RaftSnapshot.cfg` but logs of two entries and one client request, `Durable` fails (20 steps: node 1 installs a snapshot at 1 of term 2 over its entry 2 of term 1, which stays stored). Those bounds take 7 million states or more, so no config runs them; the unit test `test_snapshot_discards_every_stored_entry_it_replaces` fails on this variant.
- A leader sending its live state machine, a restarted node taking its command-line peers: the code before this check did both in the former driver, not in the functions the test runs; `Raft-LiveSnapshot.cfg` and `RaftAdd-CliPeers.cfg` show them in the model, and unit tests in simple_raft.rs pin the fixes.
- Two changes in a row need a fourth server, which the test does not have. The unit test `test_a_server_takes_the_configuration_in_its_log` drives four `RaftCore`s through the scenario of `RaftTwoChanges.tla`; on the code before this check (configurations taken when applied) node 3 is elected in term 3 without the entry committed in term 2. `test_a_new_leader_finishes_the_change_in_its_log_first` fails on that code too: a leader elected with C-old,new unapplied started a second change over it, dropping the first. `test_a_change_waits_for_the_last_one_to_commit` fails without the check that the last configuration entry is committed before a change starts.
- `handle_append_entries` commits up to `min(leaderCommit, last index)` (the code before this check): `StateMachineSafety` fails in `RaftSmall` (18 steps: a heartbeat makes a follower commit its own entry of a deposed leader's term), and `RaftReadSmall` reaches 140,113 states instead of 151,657. The unit test `test_a_heartbeat_commits_only_the_entries_it_covers` fails on that code.
- `handle_append_reply` sets `nextIndex` and `matchIndex` from the reply even when a later reply already raised them (the code before this check): `RaftMembershipOneTerm` reaches 76,741 states instead of 64,759. The unit test `test_a_crossed_reply_does_not_lower_a_peers_progress` fails on that code.
- `handle_append_reply` ignores a refusal's `match_index` (the code before this check): `RaftSmall` reaches 366,969 states instead of 238,710, `RaftMembershipSmall` 46,003 instead of 43,481 and `RaftSnapshotSmall` 81,911 instead of 39,741. A leader whose `nextIndex` fell below a follower's snapshot was refused for ever, which the model, checking no liveness, cannot see as a violation; the unit test `test_a_refusal_keeps_next_index_above_the_followers_commit` fails on that code.
- `apply_membership` ends the leader's change on any C-new it applies (the code before this check). A C-new committed but not yet applied lets the next change start, and applying it then ended that change. A node of the model applies what it commits in the same step, so the model cannot reach this; the unit test `test_a_late_c_new_does_not_end_the_next_change` fails on that code.

What the test runs of a driver and what it re-implements: a restart is `load_raft_state` and `RaftCore::new`, and a leader replicates to `RaftCore::peers`. The test re-implements, in a few lines each: the apply loop (`apply_membership` for configuration entries, every index into the state machine), the glue around `handle_install_snapshot` (restoring the state machine and setting the applied index when it returns `restore`), taking the elected and stepped-down flags (a former leader's reads are dropped), and promotion, the catch-up timeout and C-new at any time. The driver of the product, `MultiRaft`, is run by `multi::conformance` (above, for a fixed membership) and by the simulation.

Where the code and the model differ:

- The model writes a step's term, vote and log at once, and assumes a crash keeps them. The code writes each change in one RocksDB write batch: the term and the vote together (`step_down`, `start_election`, `handle_timeout_now`), a truncation together with the entries that replace it, and a snapshot together with its configuration and the deletion of the entries it replaces. A configuration is not stored apart from the log and the snapshot. A step that both learns a higher term and then votes or appends takes two writes: first the new term with no vote, then the vote or the entries. A crash between them leaves a state that the model reaches when a node learns the term from any message, and the node replies only after the second write. Every write is synced (`WriteOptions::set_sync(true)`) before the core returns. So a node replies to RequestVote and AppendEntries, sends RequestVote, and counts its own entries in its match index only once the change is on disk. One sync covers a leader's batch of entries. A failed write, or a value that cannot be serialized for it, aborts the process, because the core has already changed its state in memory. The assumption that a crash keeps the writes therefore covers a power failure too, provided the disk honours fsync. `test_raft_writes_are_synced`, `test_the_term_and_the_vote_are_one_write` and `test_a_truncation_and_its_appends_are_one_write` check these writes. The conformance harness's in-memory store does not check them.
- A leader sends each peer what it lacks at once after client requests and registered reads unless something is unanswered, and every `HEARTBEAT_TICKS` anyway (`MultiRaft`'s `replicate`); a reply sends the peer what it still lacks in the same round. The model sends to one peer at a time, whenever, which includes those behaviours. Retries are repeated messages, at most `MaxDuplicates` of them.
- Check-quorum: a leader that has heard no AppendEntries or InstallSnapshot reply of its term, successful or not, from a majority of its configuration (of both halves of a joint one) in the last maximum election timeout (3 s), and has led that long, steps down (`RaftCore::check_quorum`, run on the tick with the peers that the driver heard from). The model takes it at any time. Without it, the lease below can stall a cluster: when the leader's AppendEntries reach a follower whose replies are lost, and the leader and the third server cannot reach each other, the follower keeps ignoring the third server's RequestVote while the leader commits nothing. `test_check_quorum_ends_an_asymmetric_partition` drives that partition on three `RaftCore`s and fails without the step-down. That the cluster then elects a leader is liveness, which TLC does not check. The model's coverage of the step-down is narrow: `RaftRead.cfg` leaves it out, and `RaftReadSmall.cfg`, the only config with both reads and the step-down, has one term, so no leader follows the one that stepped down; it shows only that a leader that stepped down does not serve its reads. The step-down with elections in later terms is in `RaftSmall`, `Raft`, the membership and the snapshot configs, none of which has reads. The time the code adds (the window, replies stamped when handled, a snapshot in flight counted as an answer) is not modelled.
- A server that heard from a leader of its term within the minimum election timeout (1.5 s), or is the leader, ignores a RequestVote of a higher term not marked as a leadership transfer: it neither takes the term nor votes (Raft dissertation 4.2.3). Without it, a server removed by C-new, which the leader stops replicating to before C-new reaches it, keeps the joint configuration, counts itself, and deposes the leader with every election timeout. The rule depends on time, which the model does not have; an ignored RequestVote is a lost message in the model. At every RequestVote delivery the conformance test also runs `handle_request_vote` told that the leader is recent, and checks that it changes nothing, writes nothing and replies with a lower term, which the candidate drops. A contact counts only in the term it was made in, so it is void once the server takes a higher term (a vote, its own campaign, a transfer). Liveness is not checked by the model; `dynamic_membership_test.sh` keeps the removed server running and checks that the leader and its term do not change.
- The model has no TimeoutNow message: it takes the receiver's side with the code's guard (the sender another voter of the receiver's configuration, the term the receiver's, the receiver a voter that is not the leader); any voter of the receiver's configuration in the receiver's term or a later one stands for the sender. The step is then an election timeout, so the guard removes no state the model reaches through `Timeout`, and the state counts do not change. The code has no sender either: nothing sends TimeoutNow but a call to `POST /raft/timeout_now`.
- Membership steps run on the leader's tick (promotion, the catch-up timeout, C-new); the model takes them at any time, which includes every tick. The catch-up timeout is a nondeterministic step. The code needs 10 successful rounds to promote a server, the model `CatchUpRounds` (1 in every config; the test sets `RaftCore::catch_up_rounds` to it). Configuration versions are not modelled.
- A read is confirmed only by successful AppendEntries replies and by InstallSnapshot replies; a refused one of the leader's term would confirm leadership as well, so the code is stricter than it needs to be. A read's majority is counted in the configuration of the moment it is acked, in the code and the model, and the read stays confirmed when the configuration changes after. This is the dissertation's rule (6.4): the acks show that no leader of a later term existed when the leader sent the round, a fact about that moment, judged with the configuration the leader used then (4.1: a server uses the latest configuration in its log); a later configuration does not undo it. Counting the acks again in the configuration of the moment the read is served, as the model did before, is safe in `RaftReadMembership.cfg` as well (261,656 states, no violation) but it judges past acks by a configuration they were not sent under: a read already confirmed waits again for a server added after it, and acks too few for the old configuration can count once a server is removed. The conformance test tells the two rules apart by the count. `RaftReadMembership.cfg` is the only config with reads and a membership change; none has reads and snapshots.
- The leader counts its own last index as stored. Applying follows the commit index in the same event, so the model treats committed entries as applied (a node keeps its state machine on installing a snapshot only if it applied past it).
- Bounds: `MaxLogLen` is a state constraint, as are the messages in flight; states beyond them are neither counted nor explored, by TLC and the test alike. Snapshots are taken by any server at any time within `MaxSnapshots`; the code takes one past 100 entries.

Not modelled: more than one server added or removed at once (the API changes one at a time), more than one membership change in a run except along the scenario of `RaftTwoChanges.tla` (`MaxConfigChanges = 1` in every exhaustive config: a second change needs logs of six entries; two leaders each starting a change are a gap, below), more than one read, client replies (`pending_replies`), the single-node shortcuts beyond what the model's configurations reach, leader transfer, and the state machine's contents beyond which entries it applied. Bounded model checking, not a proof.

**Gap: two leaders each starting a change.** A leader of a later term may start a change while a C-old,new of an earlier leader, which it does not hold, is still in another server's log; the dissertation's errata for single-server changes is of this kind. No exhaustive config reaches it. `RaftMembershipSmall`'s bounds with two changes (138,431 states, 25 s) do not: with s1 and s2 the only members, a leader of term 2 needs the vote of the other member, and a member holding a C-old,new of term 1 refuses a candidate without it, whose log is less up to date (TLC finds no state with C-old,new entries of two terms). With three members, two terms, logs of three entries, two changes and two messages in flight, TLC reaches the case in 10 steps (s2 leads term 2 and appends C-old,new over s1's C-old,new of term 1, held by s1 alone), but the safety check did not finish within 25 minutes on a shared machine. The argument the code relies on is joint consensus: a C-old,new needs a majority of C-old, so two changes that start from the same committed configuration have quorums that intersect, and at most one of them can commit. A faster model of this case (a scenario like `RaftTwoChanges.tla`, or a model of configurations alone) is left to do.

## TLC: a server that was away does not disturb the leader

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -deadlock -workers 1 -config formal/tla/PreVote.cfg formal/tla/PreVote.tla
```

A server that hears from no leader asks the others whether they would vote for it before it takes the next term (PreVote, Raft dissertation 9.6). Without that, one that was cut off comes back with a higher term, its answer to the leader's next message ends the leader's rule, and the range has no leader until the next election. `Raft.tla` cannot show this: a leader that steps down is safe.

`PreVote.tla` has a leader, servers that hear from it (a majority with it), and servers that are away, restart, and come back at any time, perhaps from an earlier term. A message can arrive late, again, or never. As long as the leader runs, it leads (`LeaderStays`) and no server goes to a higher term (`TermStays`). The leader can stop, and then another one can be elected, one in a term (`OneLeader`). `PreVote.cfg` has three servers (56,452 distinct states), `PreVote-Five.cfg` five, of which two are away and would vote for each other (377,049). The variants must fail:

- `PreVote-CampaignAtOnce.cfg` (`LeaderStays`): the code before PreVote.
- `PreVote-NoContact.cfg` (`LeaderStays`): a server grants a PreVote although it hears from the leader.
- `PreVote-Happens.cfg` (`NeverElected`): another leader is elected after the first one stopped, so PreVote does not hold up every election. That one always is elected in the end is in `RaftLiveness.tla`.

The model assumes that the servers that hear from the leader do so within every shortest election timeout, and that all have the same log, the worst case: a log that is behind gets no vote either.

**Conformance with the code.** `dfs/raftstore/src/raft/pre_vote_conformance.rs` runs the steps of `PreVote.cfg` on three `RaftCore`s and must reach as many states as TLC (`cargo test` without the stop of the leader, 149 states). When a contact counts as recent is the clock's part, in `MultiRaft`; `a_node_that_was_away_does_not_disturb_the_leader` in the simulation runs that, with members cut off and switched off. 

## TLC: Raft liveness

```sh
java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -workers auto -config formal/tla/RaftLiveness.cfg formal/tla/RaftLiveness.tla
```

`formal/tla/RaftLiveness.tla` checks what `Raft.tla` cannot: that the Raft of `dfs/raftstore/src/raft.rs` makes progress. It is a separate, smaller model with abstract time, three servers and temporal properties checked under fairness; it leaves out membership changes, crashes, reads and the state machine, and has one client request. The header of the module maps each action to the code.

Time is counted in ticks. After each tick, every node whose tick handler has something to do (a leader, or a node whose election timer ran out) runs it once; each node's interval has its own fixed phase, so the handlers run in one order every tick, any order with `AnyPhase`. While the network works it is synchronous: a message reaches its receiver before the receiver's next handler runs, and the next tick waits for every message in flight, so a request and its reply take less than a tick. The model keeps `MultiRaft`'s timers in coarser ticks: the election timer (`Tmin = 2` to `Tmax = 4` ticks, the 1:2 ratio of `ELECTION_TICKS`), restarted by an AppendEntries or InstallSnapshot of the node's term or later and by a vote granted, and redrawn when the node asks for votes, campaigns, or check-quorum steps it down (a leader deposed by a higher term keeps its old timer and campaigns at its next tick, as in the code); the leader contact of the §4.2.3 rule (a node that is the leader, or heard from a leader of its term within `Tmin`, ignores a RequestVote of a higher term that is not a transfer); and check-quorum (a leader that has led for `Tmax` and heard a reply of its term from no majority within `Tmax` steps down, keeping its term). RaftCore's rules are those of `Raft.tla`: votes, the NoOp of a new leader, AppendEntries with prev and the follower's merge and commit rule, a refusal carrying the follower's commit index, `nextIndex`/`matchIndex` never lowered by a crossed reply and never below `matchIndex + 1`, the snapshot sent when `nextIndex` is in the leader's snapshot, and TimeoutNow (an operator's, to a follower holding the leader's log) making a candidate whose RequestVote the lease does not stop. A node whose timer ran out asks with a PreVote first, as `MultiRaft` does, and campaigns with a majority. A leader sends a peer an `append` if none is in flight to it, else an empty `heartbeat` on a tick or a client request if none is in flight, and a reply that leaves the peer behind sends the next `append` at once.

Randomness and fairness. Every action of the protocol is weakly fair: ticks happen, each node runs its handler, each link delivers what is sent on it, the client sends its request to a leader until it is committed, and the fault happens. TimeoutNow and log compaction may happen or not. The random election timeouts are replaced by fixed ones after the first draw: a healthy server draws `Tmin + (i - 1) % (Tmax - Tmin)` (no three-way tie), a faulty one `Tmax`. Random draws break ties and let a healthy server win the race against a faulty one with probability 1; the fixed draws take that outcome at once. The first timeouts are any of `Tmin..Tmax` with `Starter = 0` (so the first election may split); otherwise server `Starter` draws `Tmin` first, or, if there is none of that id, all draw `Tmax`. With random first timeouts in the `Unheard` topology, TLC finds terms rising for ever: the healthy servers' timeouts both at `Tmax`, server 1 earlier in the phase order, so it wins every race, gets every vote and never hears of it. PreVote ends that, as server 1 never hears that it would get the votes: `RaftLiveness-UnheardTie.cfg` checks it, and `RaftLiveness-NoPreVote.cfg` is the same without PreVote.

Two abstractions keep the state space finite. A candidate whose term is already above every other server's keeps it when it campaigns again: only the order of terms matters to the code, and receivers see a term above theirs either way; this bounds a server that campaigns alone for ever. `TermsBounded` (every term at most `MaxTermBound`) is a diagnostic invariant: if it fails, the model has a behaviour whose terms grow without bound, which TLC cannot check for liveness, and the trace shows it. No symmetry reduction or VIEW is used: TLC's liveness checking is not sound with them, and the servers are not symmetric anyway (fixed timeouts, phases, faults).

Faults. `Fault` happens once, at any time; after it, requests to a server of `Unreachable` are lost (escape 47: its peers had a wrong address for it, while its own requests and their replies, on the same connection, went through), and replies to the requests of a server of `Unheard` are lost (escape 10's asymmetric partition). `Healthy` is the other servers; the client sends its request after the fault in a config with one.

Properties: `StableLeader`, eventually a server leads for good with every healthy server in its term (with `Unreachable`, server 1 may be that leader: it reaches the others and hears them); `RequestCommitted`, the request is eventually committed by a healthy server; `AllCatchUp`, eventually every server holds the request committed. `OneLeaderPerTerm` is a sanity invariant.

| Config | Bounds | States |
| :-- | :-- | --: |
| `RaftLiveness.cfg` | no fault; any first timeouts, any phase order; `StableLeader`, `AllCatchUp` | 560,352 (4 min on two cores) |
| `RaftLiveness-Snapshot.cfg` | no fault; one TimeoutNow and one compaction, phases by id; `StableLeader`, `AllCatchUp` | 1,123,488 (11 min on two cores) |
| `RaftLiveness-Unreachable.cfg` | escape 47's topology: no request reaches server 1 after the fault; `StableLeader`, `RequestCommitted` | 395,217 |
| `RaftLiveness-Unheard.cfg` | escape 10's topology: replies to server 1's requests are lost after the fault; `StableLeader`, `RequestCommitted` | 820,272 (16 min on three shared cores) |
| `RaftLiveness-UnheardTie.cfg` | the same, with every first timeout `Tmax`, so server 1 would win every race; `StableLeader`, `RequestCommitted` | 1,767,886 (27 min on two shared cores) |

The two configs without a fault take a pre-vote request and its reply as one step (`AskAtOnce`), so an answer that grows old on its way is only in the configs with a fault; with the two apart, `RaftLiveness-Snapshot.cfg` had passed 4.5 million states and was still growing. In `RaftLiveness-Unreachable.cfg` server 1 asks for votes for ever after the fault; servers 2 and 3 hear from their leader and refuse, so it stays and commits. In `RaftLiveness-Unheard.cfg` server 1, if it leads when the fault comes, steps down by check-quorum, and its later campaigns get no reply.

Each variant breaks the code in one place and must violate the one property its config checks (TLC exit 13, and 12 for the invariant of the first one):

- `RaftLiveness-NoPreVote.cfg` (`TermsBounded`): a node campaigns as soon as its timer runs out. Server 1 wins every race against the others, gets every vote and never hears of it, so the terms rise for ever.
- `RaftLiveness-IgnoreHint.cfg` (`AllCatchUp`, escape 44): a refusal's commit index is ignored, as before 55a9554. Server 1 compacts its committed entry 1; server 2 is elected by a TimeoutNow and appends its NoOp at 2; a heartbeat and an AppendEntries of prev 2, sent together on the client's request, are both refused, so `nextIndex` drops to 1, below server 1's snapshot, and every later request is refused.
- `RaftLiveness-WrongAddress.cfg` (`AllCatchUp`, escape 47): the topology of `RaftLiveness-Unreachable.cfg`. Server 1 never gets the request; the passing config shows the other two still elect and commit, which is what the deployment saw.
- `RaftLiveness-NoCheckQuorum.cfg` (`RequestCommitted`, escape 10): the topology of `RaftLiveness-Unheard.cfg` without check-quorum. Server 1 leads when the fault comes and leads for ever: its heartbeats keep the others' timers and leases fresh, and no reply reaches it, so nothing commits.
- `RaftLiveness-MatchAtSnapshot.cfg` (`AllCatchUp`, escape 49): `become_leader` sets every `matchIndex` to the leader's snapshot index, as the code did before the fix (`Raft.tla`'s `BecomeLeader` copied it). A refusal keeps `nextIndex` above `matchIndex`, so `nextIndex` never reaches the snapshot and the leader never sends it: a follower that lacks entries the leader has compacted never catches up. Server 3, which has compacted its log at 3, is elected while server 1 holds only entry 1. This model found the bug; the code and `Raft.tla` now start `matchIndex` at 0 (the dissertation's rule), also for a server added to the configuration (`update_peer_tracking`, `UpdatePeers`), which this model, having no membership change, does not check.

Escape 4 (a removed server deposing the leader for ever) is not a variant: with `Lease` false, a server that cannot be reached deposes every leader, the terms of all servers grow without bound, and the model has no finite cycle for TLC to report (`TermsBounded` fails instead). Escapes 12 and 13 (the lease surviving a term change; an event-loop stall) need the lease's term and stalls, which the model does not have.

**No conformance test**, and one known difference. The model was written for an earlier driver, which kept one AppendEntries and one heartbeat on the way to each peer. `MultiRaft::replicate` has one: it sends a peer all that it lacks when new entries come and nothing is unanswered, and every `HEARTBEAT_TICKS` whether answered or not. The timers, the lease, check-quorum and PreVote are the same rules in both. What the model says about progress has not been checked for the driver's way of sending; the simulation checks that every range makes progress again after its faults. The `RaftCore` decisions the model shares with `Raft.tla` are covered by that model's conformance test; this model is kept in step with the code by hand. What it does not cover: crashes and restarts, membership changes, reads, more than one client request, message loss other than the two fault topologies, delays longer than a tick (escapes 14 and 17: slow snapshots, many AppendEntries in flight), stalls of the event loop (13), a server whose term is ahead of the others' by more than one (its term is capped, not modelled faithfully past "above"), and anything below the driver (disk, HTTP, serialization). The fixed timeouts after the first draw are an assumption standing for randomness, not a proof that random timeouts terminate.
