#!/usr/bin/env bash
set -euo pipefail

: "${VERUS:?Set VERUS to the Verus executable}"
: "${TLA2TOOLS_JAR:?Set TLA2TOOLS_JAR to tla2tools.jar}"
: "${LEAN:?Set LEAN to the Lean executable}"
root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

LEAN="$LEAN" VERUS="$VERUS" "$root/formal/lean/check.sh"

"$VERUS" --no-external-by-default "$root/formal/verus/read_bounds.rs"
"$VERUS" --crate-type=lib "$root/dfs/chunkserver/src/epoch.rs"
verus_bin_dir=$(dirname "$(command -v "$VERUS")")
PATH="$verus_bin_dir:$PATH" RUSTUP_TOOLCHAIN=1.100.0 CARGO_TARGET_DIR="$tmp/verus-target" \
    cargo verus verify --locked --manifest-path "$root/formal/verus/fence/Cargo.toml"
java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 1 -metadir "$tmp/atomic" \
    -config "$root/formal/tla/Atomic.cfg" "$root/formal/tla/Epoch.tla"

set +e
java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 1 -metadir "$tmp/non-atomic" \
    -config "$root/formal/tla/NonAtomic.cfg" "$root/formal/tla/Epoch.tla" > "$tmp/counterexample" 2>&1
status=$?
set -e
cat "$tmp/counterexample"
if [[ $status -ne 12 ]] || ! grep -Fq 'Invariant Monotonic is violated' "$tmp/counterexample"; then
    echo 'Expected the non-atomic model to violate Monotonic (TLC exit 12).' >&2
    exit 1
fi

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/shard-epoch" \
    -config "$root/formal/tla/ShardEpoch.cfg" "$root/formal/tla/ShardEpoch.tla"
for variant in Shared:LeaderNotFencedByOtherShard Unfenced:NoStaleAdmit AnyNode:LeaderNotFencedByNonLeader; do
    mode=${variant%%:*}
    invariant=${variant#*:}
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/shard-epoch-$mode" \
        -config "$root/formal/tla/ShardEpoch-$mode.cfg" "$root/formal/tla/ShardEpoch.tla" > "$tmp/shard-epoch-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/shard-epoch-$mode.log"
    if [[ $status -ne 12 ]] || ! grep -Fq "Invariant $invariant is violated" "$tmp/shard-epoch-$mode.log"; then
        echo "Expected the $mode shard epoch variant to violate $invariant (TLC exit 12)." >&2
        exit 1
    fi
done

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/rename" \
    -config "$root/formal/tla/Rename.cfg" "$root/formal/tla/Rename.tla"
set +e
java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/rename-unsafe" \
    -config "$root/formal/tla/RenameUnsafe.cfg" "$root/formal/tla/Rename.tla" > "$tmp/rename-counterexample" 2>&1
status=$?
set -e
cat "$tmp/rename-counterexample"
if [[ $status -ne 12 ]] || ! grep -Fq 'Invariant NoDataLoss is violated' "$tmp/rename-counterexample"; then
    echo 'Expected the unsafe rename model to violate NoDataLoss (TLC exit 12).' >&2
    exit 1
fi

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/rename-decision" \
    -config "$root/formal/tla/RenameDecision.cfg" "$root/formal/tla/RenameDecision.tla"
set +e
java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/rename-undecided" \
    -config "$root/formal/tla/RenameDecision-Undecided.cfg" "$root/formal/tla/RenameDecision.tla" > "$tmp/undecided-counterexample" 2>&1
status=$?
set -e
cat "$tmp/undecided-counterexample"
if [[ $status -ne 12 ]] || ! grep -Fq 'Invariant EndsAtomically is violated' "$tmp/undecided-counterexample"; then
    echo 'Expected the undecided rename model to violate EndsAtomically (TLC exit 12).' >&2
    exit 1
fi
set +e
java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/rename-collected" \
    -config "$root/formal/tla/RenameDecision-Collected.cfg" "$root/formal/tla/RenameDecision.tla" > "$tmp/collected-counterexample" 2>&1
status=$?
set -e
cat "$tmp/collected-counterexample"
if [[ $status -ne 12 ]] || ! grep -Fq 'Invariant EndsAtomically is violated' "$tmp/collected-counterexample"; then
    echo 'Expected the collected rename model to violate EndsAtomically (TLC exit 12).' >&2
    exit 1
fi

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/rename-concurrent" \
    -config "$root/formal/tla/RenameConcurrent.cfg" "$root/formal/tla/RenameConcurrent.tla"
set +e
java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/rename-unlocked" \
    -config "$root/formal/tla/RenameConcurrentUnlocked.cfg" "$root/formal/tla/RenameConcurrent.tla" > "$tmp/unlocked-counterexample" 2>&1
status=$?
set -e
cat "$tmp/unlocked-counterexample"
if [[ $status -ne 12 ]] || ! grep -Fq 'Invariant AtMostOneWinner is violated' "$tmp/unlocked-counterexample"; then
    echo 'Expected the unlocked rename model to violate AtMostOneWinner (TLC exit 12).' >&2
    exit 1
fi

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/rename-source" \
    -config "$root/formal/tla/RenameSource.cfg" "$root/formal/tla/RenameSource.tla"
set +e
java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/rename-source-read" \
    -config "$root/formal/tla/RenameSource-ContentAtRead.cfg" "$root/formal/tla/RenameSource.tla" > "$tmp/rename-source-counterexample" 2>&1
status=$?
set -e
cat "$tmp/rename-source-counterexample"
if [[ $status -ne 12 ]] || ! grep -Fq 'Invariant LatestKept is violated' "$tmp/rename-source-counterexample"; then
    echo 'Expected the rename of the content read to violate LatestKept (TLC exit 12).' >&2
    exit 1
fi

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/block-locations" \
    -config "$root/formal/tla/BlockLocations.cfg" "$root/formal/tla/BlockLocations.tla"
set +e
java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/block-locations-unfixed" \
    -config "$root/formal/tla/BlockLocationsUnfixed.cfg" "$root/formal/tla/BlockLocations.tla" > "$tmp/block-locations-counterexample" 2>&1
status=$?
set -e
cat "$tmp/block-locations-counterexample"
if [[ $status -ne 12 ]] || ! grep -Fq 'Invariant LocationsHeld is violated' "$tmp/block-locations-counterexample"; then
    echo 'Expected the unfixed block location model to violate LocationsHeld (TLC exit 12).' >&2
    exit 1
fi

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/block-write" \
    -config "$root/formal/tla/BlockWrite.cfg" "$root/formal/tla/BlockWrite.tla"
for variant in RecordAllocated:LocationsHeld OneCopy:Durable; do
    mode=${variant%%:*}
    invariant=${variant#*:}
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/block-write-$mode" \
        -config "$root/formal/tla/BlockWrite-$mode.cfg" "$root/formal/tla/BlockWrite.tla" > "$tmp/block-write-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/block-write-$mode.log"
    if [[ $status -ne 12 ]] || ! grep -Fq "Invariant $invariant is violated" "$tmp/block-write-$mode.log"; then
        echo "Expected the $mode block write variant to violate $invariant (TLC exit 12)." >&2
        exit 1
    fi
done

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/moving-blocks" \
    -config "$root/formal/tla/MovingBlocks.cfg" "$root/formal/tla/MovingBlocks.tla"
# DestCopies is a known gap in the code, not a former design (formal/README.md).
for mode in RecordWhileLocked DestCopies; do
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/moving-blocks-$mode" \
        -config "$root/formal/tla/MovingBlocks-$mode.cfg" "$root/formal/tla/MovingBlocks.tla" > "$tmp/moving-blocks-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/moving-blocks-$mode.log"
    if [[ $status -ne 12 ]] || ! grep -Fq "Invariant Held is violated" "$tmp/moving-blocks-$mode.log"; then
        echo "Expected the $mode moving blocks variant to violate Held (TLC exit 12)." >&2
        exit 1
    fi
done

for mode in "" -Three; do
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/block-audit$mode" \
        -config "$root/formal/tla/BlockAudit$mode.cfg" "$root/formal/tla/BlockAudit.tla"
done
for variant in "NoAudit:13:Temporal properties were violated" "NoInPlace:13:Temporal properties were violated" \
    "NoRecheck:13:Temporal properties were violated" "Overlap:12:Invariant NoDeleteOfListed is violated"; do
    IFS=: read -r mode code message <<< "$variant"
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/block-audit-$mode" \
        -config "$root/formal/tla/BlockAudit-$mode.cfg" "$root/formal/tla/BlockAudit.tla" > "$tmp/block-audit-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/block-audit-$mode.log"
    if [[ $status -ne $code ]] || ! grep -Fq "$message" "$tmp/block-audit-$mode.log"; then
        echo "Expected the $mode block audit variant to fail: $message (TLC exit $code)." >&2
        exit 1
    fi
done

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/rack-spread" \
    -config "$root/formal/tla/RackSpread.cfg" "$root/formal/tla/RackSpread.tla"
for variant in "NoRespread:13:Temporal properties were violated" "BlindMoves:13:Temporal properties were violated" \
    "BlindHeal:13:Action property HealsApart is violated"; do
    IFS=: read -r mode code message <<< "$variant"
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/rack-spread-$mode" \
        -config "$root/formal/tla/RackSpread-$mode.cfg" "$root/formal/tla/RackSpread.tla" > "$tmp/rack-spread-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/rack-spread-$mode.log"
    if [[ $status -ne $code ]] || ! grep -Fq "$message" "$tmp/rack-spread-$mode.log"; then
        echo "Expected the $mode rack variant to fail: $message (TLC exit $code)." >&2
        exit 1
    fi
done

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/shard-split" \
    -config "$root/formal/tla/ShardSplit.cfg" "$root/formal/tla/ShardSplit.tla"
for mode in deleteFirst noFreeze noTombstones lastSentBase; do
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/shard-split-$mode" \
        -config "$root/formal/tla/ShardSplit-$mode.cfg" "$root/formal/tla/ShardSplit.tla" > "$tmp/shard-split-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/shard-split-$mode.log"
    if [[ $status -ne 12 ]] || ! grep -Fq 'Invariant NoLostWrite is violated' "$tmp/shard-split-$mode.log"; then
        echo "Expected the $mode shard split variant to violate NoLostWrite (TLC exit 12)." >&2
        exit 1
    fi
done

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/object-put" \
    -config "$root/formal/tla/ObjectPut.cfg" "$root/formal/tla/ObjectPut.tla"
for variant in deleteThenCreate:Consistent checkAtStage:PreconditionsHold noRecord:RetriesSucceed; do
    mode=${variant%%:*}
    invariant=${variant#*:}
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/object-put-$mode" \
        -config "$root/formal/tla/ObjectPut-$mode.cfg" "$root/formal/tla/ObjectPut.tla" > "$tmp/object-put-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/object-put-$mode.log"
    if [[ $status -ne 12 ]] || ! grep -Fq "Invariant $invariant is violated" "$tmp/object-put-$mode.log"; then
        echo "Expected the $mode object put variant to violate $invariant (TLC exit 12)." >&2
        exit 1
    fi
done

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/ec-convert" \
    -config "$root/formal/tla/EcConvert.cfg" "$root/formal/tla/EcConvert.tla"
for variant in Unguarded:Current KeepTracked:Readable NoVerify:Intact; do
    mode=${variant%%:*}
    invariant=${variant#*:}
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/ec-convert-$mode" \
        -config "$root/formal/tla/EcConvert-$mode.cfg" "$root/formal/tla/EcConvert.tla" > "$tmp/ec-convert-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/ec-convert-$mode.log"
    if [[ $status -ne 12 ]] || ! grep -Fq "Invariant $invariant is violated" "$tmp/ec-convert-$mode.log"; then
        echo "Expected the $mode EC conversion variant to violate $invariant (TLC exit 12)." >&2
        exit 1
    fi
done

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/block-gc" \
    -config "$root/formal/tla/BlockGc.cfg" "$root/formal/tla/BlockGc.tla"
for variant in NoGrace:ReadsComplete GcRenameSource:Listed DropKept:Listed ReadSource:ReadsComplete; do
    mode=${variant%%:*}
    invariant=${variant#*:}
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/block-gc-$mode" \
        -config "$root/formal/tla/BlockGc-$mode.cfg" "$root/formal/tla/BlockGc.tla" > "$tmp/block-gc-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/block-gc-$mode.log"
    if [[ $status -ne 12 ]] || ! grep -Fq "Invariant $invariant is violated" "$tmp/block-gc-$mode.log"; then
        echo "Expected the $mode block GC variant to violate $invariant (TLC exit 12)." >&2
        exit 1
    fi
done

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/kv-propose" \
    -config "$root/formal/tla/KvPropose.cfg" "$root/formal/tla/KvPropose.tla"
for mode in NoLatch ReleaseEarly NoWait StaleTerm; do
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/kv-propose-$mode" \
        -config "$root/formal/tla/KvPropose-$mode.cfg" "$root/formal/tla/KvPropose.tla" > "$tmp/kv-propose-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/kv-propose-$mode.log"
    if [[ $status -ne 12 ]] || ! grep -Fq "Invariant NoLostUpdate is violated" "$tmp/kv-propose-$mode.log"; then
        echo "Expected the $mode evaluation variant to violate NoLostUpdate (TLC exit 12)." >&2
        exit 1
    fi
done

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/disk-state" \
    -config "$root/formal/tla/DiskState.cfg" "$root/formal/tla/DiskState.tla"
for variant in TwoWrites:AppliedOnce TwoDatabases:NothingMissing InstallInTwo:NothingMissing; do
    mode=${variant%%:*}
    invariant=${variant#*:}
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/disk-state-$mode" \
        -config "$root/formal/tla/DiskState-$mode.cfg" "$root/formal/tla/DiskState.tla" > "$tmp/disk-state-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/disk-state-$mode.log"
    if [[ $status -ne 12 ]] || ! grep -Fq "Invariant $invariant is violated" "$tmp/disk-state-$mode.log"; then
        echo "Expected the $mode disk state variant to violate $invariant (TLC exit 12)." >&2
        exit 1
    fi
done

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/round-sync" \
    -config "$root/formal/tla/RoundSync.cfg" "$root/formal/tla/RoundSync.tla"
for mode in SendEarly LeaveOut; do
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/round-sync-$mode" \
        -config "$root/formal/tla/RoundSync-$mode.cfg" "$root/formal/tla/RoundSync.tla" > "$tmp/round-sync-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/round-sync-$mode.log"
    if [[ $status -ne 12 ]] || ! grep -Fq "Invariant PromisesKept is violated" "$tmp/round-sync-$mode.log"; then
        echo "Expected the $mode round variant to violate PromisesKept (TLC exit 12)." >&2
        exit 1
    fi
done

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers auto -metadir "$tmp/RaftRemoval" \
    -config "$root/formal/tla/RaftRemoval.cfg" "$root/formal/tla/RaftRemoval.tla"
for model in RangeSplit SplitSnapshots SplitQuorum SplitQuorum-Removed RequestRecord RenameLock RenameLock-Opposite BucketClose CopyNames DiskId RangeMerge RecoverAlone MasterList HealRacks HealShards HealShards-Spares; do
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/$model" \
        -config "$root/formal/tla/$model.cfg" "$root/formal/tla/${model%%-*}.tla"
done
for variant in "RangeSplit-NoVersion:12:Invariant RightState is violated" "RangeSplit-Overlap:12:Invariant OneOwner is violated" \
    "RangeSplit-NoCreate:13:Temporal properties were violated" "SplitSnapshots-Old:13:Temporal properties were violated" \
    "RequestRecord-NoRecord:12:Invariant AppliedOnce is violated" "RequestRecord-LeftBehind:12:Invariant AppliedOnce is violated" \
    "RequestRecord-NoFloor:12:Invariant AppliedOnce is violated" "RequestRecord-FloorLeftBehind:12:Invariant AppliedOnce is violated" \
    "RequestRecord-DropAbove:12:Invariant AppliedOnce is violated" "RequestRecord-BelowFloor:12:Invariant OwnGeneration is violated" "RequestRecord-NoTombstone:12:Invariant OwnGeneration is violated" \
    "RenameLock-NoLock:12:Invariant NothingBack is violated" "RenameLock-DropDecision:12:Invariant OnePlace is violated" \
    "RenameLock-NoFloor:12:Invariant NothingBack is violated" "RenameLock-Refuses:13:Action property Refusals is violated" "RenameLock-DeleteFirst:12:Invariant NothingLost is violated" \
    "BucketClose-CheckFirst:12:Invariant NoOrphans is violated" "BucketClose-KeepStaged:12:Invariant NoOrphans is violated" \
    "BucketClose-NoIds:12:Invariant NoOrphans is violated" \
    "CopyNames-AnyCopy:12:Invariant Held is violated" "CopyNames-LastName:12:Invariant Held is violated" \
    "CopyNames-AnyVersion:12:Invariant Held is violated" \
    "DiskId-Majority:12:Invariant Remembers is violated" "DiskId-Forgets:12:Invariant Remembers is violated" "DiskId-Begins:12:Invariant NeverBegins is violated" \
    "RecoverAlone-Three:12:Invariant NothingLost is violated" "RecoverAlone-Known:12:Invariant NothingLost is violated" \
    "RecoverAlone-Both:12:Invariant NothingLost is violated" "RecoverAlone-Happens:12:Invariant NeverAlone is violated" \
    "RangeMerge-Majority:12:Invariant NothingLost is violated" "RangeMerge-ThawFirst:12:Invariant OneOwner is violated" \
    "RangeMerge-Forgets:12:Invariant OneOwner is violated" "RangeMerge-Reads:12:Invariant NoOldReads is violated" "RangeMerge-Happens:12:Invariant NeverMerges is violated" \
    "RaftRemoval-Start:12:Invariant NotBegun is violated" "RaftRemoval-AsFirst:12:Invariant ElectionSafety is violated" "RaftRemoval-Votes:12:Invariant ElectionSafety is violated" \
    "RaftRemoval-Earlier:12:Invariant OnAMajority is violated" \
    "SplitQuorum-Delete:12:Invariant OnAMajority is violated" "SplitQuorum-Jump:12:Invariant OnAMajority is violated" "SplitQuorum-LastOnly:12:Invariant OnAMajority is violated" \
    "HealRacks-Replaces:13:Action property StaysInTwo is violated" "HealRacks-Unnoticed:13:Action property AlwaysInTwo is violated" \
    "HealRacks-Gathered:13:Temporal properties were violated" "HealShards-Replaces:12:Invariant StaysApart is violated" \
    "HealShards-All:13:Temporal properties were violated" "HealShards-Forgets:13:Temporal properties were violated" \
    "MasterList-First:13:Temporal properties were violated" "MasterList-SeedsOnce:13:Temporal properties were violated" \
    "MasterList-StaysOut:13:Temporal properties were violated" "MasterList-Latest:13:Action property NeverBack is violated" \
    "MasterList-SameNumber:12:Invariant OneList is violated" "MasterList-DropRecord:12:Invariant Remembers is violated" \
    "MasterList-Lost:12:Invariant NeverLost is violated"; do
    IFS=: read -r mode code message <<< "$variant"
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/$mode" \
        -config "$root/formal/tla/$mode.cfg" "$root/formal/tla/${mode%%-*}.tla" > "$tmp/$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/$mode.log"
    if [[ $status -ne $code ]] || ! grep -Fq "$message" "$tmp/$mode.log"; then
        echo "Expected $mode to fail: $message (TLC exit $code)." >&2
        exit 1
    fi
done

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/client-dedup" \
    -config "$root/formal/tla/ClientDedup.cfg" "$root/formal/tla/ClientDedup.tla"
for variant in NoTable:AppliedOnce NewSeq:AppliedOnce AckOwn:AnswersFirst NoStaleCheck:AppliedOnce; do
    mode=${variant%%:*}
    invariant=${variant#*:}
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/client-dedup-$mode" \
        -config "$root/formal/tla/ClientDedup-$mode.cfg" "$root/formal/tla/ClientDedup.tla" > "$tmp/client-dedup-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/client-dedup-$mode.log"
    if [[ $status -ne 12 ]] || ! grep -Fq "Invariant $invariant is violated" "$tmp/client-dedup-$mode.log"; then
        echo "Expected the $mode client dedup variant to violate $invariant (TLC exit 12)." >&2
        exit 1
    fi
done

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/client-session-expiry" \
    -config "$root/formal/tla/ClientSessionExpiry.cfg" "$root/formal/tla/ClientSessionExpiry.tla"
for mode in Recreate NoTombstone MoveUncertain; do
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/client-session-expiry-$mode" \
        -config "$root/formal/tla/ClientSessionExpiry-$mode.cfg" "$root/formal/tla/ClientSessionExpiry.tla" > "$tmp/client-session-expiry-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/client-session-expiry-$mode.log"
    if [[ $status -ne 12 ]] || ! grep -Fq "Invariant AppliedOnce is violated" "$tmp/client-session-expiry-$mode.log"; then
        echo "Expected the $mode session expiry variant to violate AppliedOnce (TLC exit 12)." >&2
        exit 1
    fi
done

java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/bucket-delete" \
    -config "$root/formal/tla/BucketDelete.cfg" "$root/formal/tla/BucketDelete.tla"
for mode in checkThenDelete noCommitCheck; do
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers 1 -metadir "$tmp/bucket-delete-$mode" \
        -config "$root/formal/tla/BucketDelete-$mode.cfg" "$root/formal/tla/BucketDelete.tla" > "$tmp/bucket-delete-$mode.log" 2>&1
    status=$?
    set -e
    cat "$tmp/bucket-delete-$mode.log"
    if [[ $status -ne 12 ]] || ! grep -Fq "Invariant NoOrphans is violated" "$tmp/bucket-delete-$mode.log"; then
        echo "Expected the $mode bucket delete variant to violate NoOrphans (TLC exit 12)." >&2
        exit 1
    fi
done

# Raft: millions of states, so these runs use every core.
for cfg in RaftSmall Raft RaftReadSmall RaftRead RaftReadMembership RaftMembershipSmall RaftMembership \
    RaftMembershipOneTerm RaftSnapshotSmall RaftSnapshot; do
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers auto -metadir "$tmp/$cfg" \
        -config "$root/formal/tla/$cfg.cfg" "$root/formal/tla/Raft.tla"
done
java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers auto -metadir "$tmp/RaftTwoChanges" \
    -config "$root/formal/tla/RaftTwoChanges.cfg" "$root/formal/tla/RaftTwoChanges.tla"
for variant in Raft-NoPersistVote:ElectionSafety Raft-NoLogCheck:LeaderCompleteness \
    Raft-OldTermCommit:LeaderCompleteness Raft-ReadAtCommit:ReadFresh Raft-ReadOldAcks:ReadFresh \
    Raft-LiveSnapshot:SnapshotData Raft-CommitPastPrefix:StateMachineSafety \
    RaftSnapshot-DropSuffix:LeaderCompleteness \
    RaftSnapshot-NoConfig:SnapshotConfigCommitted RaftMembership-NoResume:LeaderFinishesChange \
    RaftAdd-CliPeers:PeersCoverConfig RaftJoin-Voter:ElectionSafety \
    RaftTwoChanges-ApplyConfig:LeaderCompleteness \
    RaftTwoChanges-Reach:BeforeLastPhase; do
    cfg=${variant%%:*}
    invariant=${variant#*:}
    module=Raft
    [[ $cfg == RaftTwoChanges-* ]] && module=RaftTwoChanges
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -deadlock -workers auto -metadir "$tmp/$cfg" \
        -config "$root/formal/tla/$cfg.cfg" "$root/formal/tla/$module.tla" > "$tmp/$cfg.log" 2>&1
    status=$?
    set -e
    cat "$tmp/$cfg.log"
    if [[ $status -ne 12 ]] || ! grep -Fq "Invariant $invariant is violated" "$tmp/$cfg.log"; then
        echo "Expected the Raft variant $cfg to violate $invariant (TLC exit 12)." >&2
        exit 1
    fi
done

# Raft liveness: temporal properties under fairness. TLC exits 13 when one
# is violated; each variant checks the one property it must violate.
for cfg in RaftLiveness RaftLiveness-Snapshot RaftLiveness-Unreachable RaftLiveness-Unheard; do
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers auto -metadir "$tmp/$cfg" \
        -config "$root/formal/tla/$cfg.cfg" "$root/formal/tla/RaftLiveness.tla"
done
for cfg in RaftLiveness-IgnoreHint RaftLiveness-MatchAtSnapshot RaftLiveness-WrongAddress \
    RaftLiveness-NoCheckQuorum; do
    set +e
    java -XX:+UseParallelGC -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers auto -metadir "$tmp/$cfg" \
        -config "$root/formal/tla/$cfg.cfg" "$root/formal/tla/RaftLiveness.tla" > "$tmp/$cfg.log" 2>&1
    status=$?
    set -e
    cat "$tmp/$cfg.log"
    if [[ $status -ne 13 ]] || ! grep -Fq 'Temporal properties were violated' "$tmp/$cfg.log"; then
        echo "Expected the Raft liveness variant $cfg to violate its property (TLC exit 13)." >&2
        exit 1
    fi
done

# The code against the models: exhaustive state exploration on the Master's
# real apply functions (see "Conformance with the code" in formal/README.md).
CONFORMANCE_FULL=1 cargo test --release --locked --manifest-path "$root/Cargo.toml" \
    -p dfs-metaserver -p raftstore --lib conformance -- --nocapture
