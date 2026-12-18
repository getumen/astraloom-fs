# Raft membership change tests

How membership changes of a Master Raft group are tested. The mechanism itself is described in [MASTER_HA.md](../MASTER_HA.md#membership-changes); the implementation is in [simple_raft.rs](../dfs/metaserver/src/simple_raft.rs).

## Mechanism in brief

- `dfs_cli cluster add-server <id> <http-url>` and `dfs_cli cluster remove-server <id>` call the `AddRaftServer` and `RemoveRaftServer` RPCs on the leader. A follower answers `Not Leader`.
- An added server first replicates as a non-voting member. When its log has matched the leader's commit index for 10 rounds, the leader commits the joint configuration C-old,new (decisions need a majority of both member sets) and then C-new. An add that has not caught up after 30 seconds is abandoned.
- A removal commits C-old,new and then C-new. A removed leader steps down once C-new is committed; a removed node stops starting elections.
- Each committed configuration has a version; one change (C-old,new plus C-new) raises it by 2.
- One change at a time. Rejected: adding an existing member (`already exists`), removing an unknown server (`not a member`), removing every member, a second change while one is in progress.
- Only Masters support membership changes; Config Server membership is fixed by `--peers`.

## Unit tests

```bash
cargo test -p dfs-metaserver --test membership_change_unit_tests
```

17 tests of the data structures: majority counting in simple and joint configurations (including single-node, five-node, and adding or removing two servers), configuration versions, catch-up progress, and the configuration change states. They do not run a Raft node.

## Integration test

```bash
bash test_scripts/dynamic_membership_test.sh
```

Runs local `master` processes, no Docker. It builds `master` and `dfs_cli` in release mode and needs `curl`, `jq` and `ss`. Node N listens on gRPC port 15050+N and Raft HTTP port 18080+N; the script fails if a port is taken. Node data and logs go to a temporary directory that is removed on exit; on failure the script prints the tail of each node's log.

Every step checks the committed configuration that `/raft/state` reports on every node, as `<Simple|Joint> <version> <member ids>`:

| Phase | Action | Expected |
|-------|--------|----------|
| 1 | start nodes 1, 2, 3 | one leader; `Simple 0 1,2,3` on all |
| 2 | start node 4 with `--join`, `add-server 4` | `Simple 2 1,2,3,4` on all; node 4 is a follower and has applied up to the leader's commit index |
| 3 | add node 4 again; remove unknown node 9; send a removal to a follower | rejected with `already exists`, `not a member` and `Not Leader`; configuration unchanged |
| 4 | remove a follower, and keep it running | `Simple 4` without it; 8 seconds later the removed node has campaigned with a higher term, and the leader and its term are unchanged |
| 5 | the leader removes itself | `Simple 6` on the remaining two; they elect a new leader; the old one is no longer leader |
| 6 | stop the old leader, start node 5 with `--join`, `add-server 5` | `Simple 8` with node 5; the commit index advances, so the two-node group still commits |

## Inspecting a running group

To start a three-node group by hand, see [MASTER_HA.md](../MASTER_HA.md#running-a-group). Then:

```bash
# role, term and progress of each node
for p in 18081 18082 18083; do
  curl -s --cacert certs/ca.crt https://localhost:$p/raft/state | jq -c '{node_id, role, current_term, commit_index, last_applied}'
done

# committed configuration and any change in progress
curl -s --cacert certs/ca.crt https://localhost:18081/raft/state | jq '{cluster_config, config_change_state}'

# the same through gRPC
./target/release/dfs_cli --master 127.0.0.1:15051 cluster info
```

`cluster_config` is `{"Simple": {"members": {...}, "version": N}}`, or `{"Joint": {"old_members": ..., "new_members": ..., "version": N}}` while a change is being committed. `config_change_state` is `"None"`, `{"AddingServers": ...}` while a new server catches up, or `{"InJointConsensus": ...}`.

## Troubleshooting

- **An add never completes**: the new node must be running and reachable at the URL given to `add-server`, which is its Raft HTTP address (`--http-port`), not its gRPC address. After 30 seconds the leader abandons the add and `config_change_state` returns to `"None"`; retry once the node is reachable.
- **`Configuration change already in progress`**: wait until `config_change_state` is `"None"`.
- **`Not Leader`**: send the request to the address in `leader_address` from `/raft/state` or `cluster info`.
