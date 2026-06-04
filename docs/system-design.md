# System Design Notes

## Goal

Build a compact replicated key-value store that is easy to reason about in an interview. The project models the core of state-machine replication without hiding the algorithm behind infrastructure.

## Data Model

Each node stores:

- `currentTerm`: monotonically increasing election term.
- `votedFor`: candidate voted for in the current term.
- `role`: follower, candidate, or leader.
- `log`: ordered commands.
- `commitIndex`: highest log entry known to be committed.
- `lastApplied`: highest committed entry applied to the key-value state.
- `state`: deterministic key-value state machine.

## Write Path

1. Client sends `put(key, value)` to the leader.
2. Leader appends the command to its local log.
3. Leader sends append requests to reachable peers.
4. If a majority acknowledges, the leader advances `commitIndex`.
5. Committed entries are applied to the state machine.
6. Followers learn the leader commit index and apply the same command.

## Election Path

1. A candidate increments its term and votes for itself.
2. It requests votes from reachable peers.
3. Peers reject stale terms and stale logs.
4. Candidate becomes leader only if it receives a majority.

## Partition Behavior

A minority partition can still contain an old leader, but it cannot commit new writes because it lacks quorum. A majority partition can elect a new leader and continue accepting writes. When the partition heals, stale leaders step down after observing the newer term.

## Consistency Model

The model demonstrates the quorum mechanism behind linearizable writes, but it is not a production implementation. Reads in this lab are local reads from a node's applied state; production Raft usually routes linearizable reads through a leader lease, read index, or quorum confirmation.

## Production Gaps

- No durable disk persistence.
- No randomized election timers.
- No snapshot compaction.
- Simplified log reconciliation.
- No client idempotency keys.
- No membership changes.
- No pre-vote optimization.

These omissions are deliberate: the project is designed to be understandable and defensible in a 45 to 60 minute interview conversation.

## Extensions Worth Adding

- Durable WAL.
- Snapshotting and log compaction.
- Read-index linearizable reads.
- Dynamic cluster membership.
- gRPC transport.
- Chaos test runner.
- Jepsen-style history checker.

