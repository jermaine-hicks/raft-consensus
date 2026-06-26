# raft-consensus

A from-scratch, polyglot implementation of the **Raft consensus algorithm**,
focused on the protocol itself — leader election, log replication, and the
term/leader **safety rules** — rather than on any particular state machine.

Two interoperating components share a single JSON RPC/state schema:

| Component | Language | Role |
|-----------|----------|------|
| `raft/python` | Python 3.10 | The consensus **core**: persistent state, randomized leader election, AppendEntries replication, commit-index advancement, and a deterministic in-process network (partitions, drops, delay, reorder). |
| `sim` | TypeScript / Node 22 | A **cluster simulator/driver** with typed RPC definitions that scripts failover/partition scenarios and asserts Raft's safety invariants over the core's exported JSON state. |

The Python core is the source of truth. The simulator drives scenarios by
shelling out to the core's `scenario_runner` CLI and reading the resulting
cluster state back as JSON — so every TypeScript test exercises the *real*
consensus implementation, not a reimplementation.

## Layout

```
raft/python/raft/        consensus core
  types.py               Role, LogEntry, Persistent/Volatile state
  messages.py            typed RPCs + JSON codec
  node.py                the RaftNode state machine (election/replication/safety)
  network.py             deterministic message bus (partition/drop/delay/reorder)
  harness.py             cluster builder + scenario interpreter
  scenario_runner.py     stdin JSON -> run -> stdout JSON (interop seam)
raft/python/tests/       pytest suite
sim/src/                 messages.ts, state.ts (invariants), driver.ts
sim/test/                vitest suite
fixtures/                shared schema + sample RPCs / scenarios
```

## Running

Python core:

```bash
cd raft/python
python -m pytest
```

TypeScript simulator (requires Python on PATH for interop):

```bash
cd sim
npm install
npm test
```

## Design notes

* **Determinism.** Nodes are pure reducers: feed a clock tick or an inbound
  RPC, get outbound RPCs back. All randomness (election timeouts, latency) is
  seeded, so any scenario replays identically.
* **1-based logs with a sentinel.** `log[0]` is a `(term 0, index 0)` sentinel
  so the paper's 1-based indexing maps onto ordinary Python slicing.
* **Safety rules implemented explicitly.** The election restriction (§5.4.1),
  the AppendEntries consistency check (§5.3), the "commit only current-term
  entries" rule (§5.4.2), and the universal "step down on higher term" rule
  (§5.1) each live in a clearly named method.

See `TASK.md` for the full acceptance criteria and `fixtures/SCHEMA.md` for the
interop contract.
