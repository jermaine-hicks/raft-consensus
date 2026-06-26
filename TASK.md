# TASK — raft-consensus

## Goal (long-horizon)

Build and maintain a correct, dependency-free implementation of the **Raft
consensus algorithm** with two interoperating components:

1. A **Python consensus core** that implements the full protocol from Raft
   Figure 2 — persistent state (`currentTerm`, `votedFor`, `log`), randomized
   leader election, AppendEntries log replication with fast backtracking,
   commit-index advancement, and all four safety rules (election restriction,
   log matching, leader completeness / commit restriction, term-step-down).
   It must run on a **deterministic in-process network** that can partition,
   drop, delay, and reorder messages.

2. A **TypeScript cluster simulator** that scripts multi-node scenarios
   (leader failover, partition + heal, lagging-follower catch-up) and asserts
   Raft's global safety invariants by reading the core's exported JSON state.

Both halves share one JSON schema (`fixtures/SCHEMA.md`). The simulator drives
the *real* Python core over that schema; it does not reimplement consensus.

## Acceptance criteria

- [ ] `cd raft/python && python -m pytest` — all tests pass.
- [ ] `cd sim && npm install && npm test` — all tests pass.
- [ ] A single leader is elected in a quiet cluster; never two leaders in one
      term (Election Safety).
- [ ] Submitted commands replicate to a majority and commit in order; every
      node's committed prefix is a prefix of the leader's (State Machine
      Safety).
- [ ] A follower isolated during progress catches up via AppendEntries
      backtracking once the partition heals (Log Matching).
- [ ] The election restriction (§5.4.1) is enforced: a node only grants a vote
      to a candidate whose log is at least as up-to-date as its own.
- [ ] The commit restriction (§5.4.2 / Figure 8) is enforced: a leader never
      marks an entry committed on replica count alone unless that entry is from
      the leader's **current term**.
- [ ] The shared JSON schema round-trips: committed fixtures decode under the
      TypeScript types, and exported cluster state matches `ClusterStateJson`.

## Out of scope

- Snapshotting / log compaction.
- Cluster membership changes (joint consensus).
- A real network transport or persistence layer (the in-process deterministic
  network and in-memory "durable" state stand in for these).
