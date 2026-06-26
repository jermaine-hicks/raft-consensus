# Shared JSON schema (Python ⇄ TypeScript interop)

Both the Python consensus core and the TypeScript simulator speak this schema.
The Python side is the source of truth; the TypeScript types in
`sim/src/messages.ts` and `sim/src/state.ts` mirror it field-for-field.

## RPC messages (`fixtures/rpc-samples.json`)

Every message is a JSON object with a `type` discriminator plus `src`, `dst`,
and `term`.

### `RequestVote`
```json
{ "type": "RequestVote", "src": "n1", "dst": "n0", "term": 2,
  "candidateId": "n1", "lastLogIndex": 3, "lastLogTerm": 1 }
```

### `RequestVoteReply`
```json
{ "type": "RequestVoteReply", "src": "n0", "dst": "n1", "term": 2,
  "voteGranted": true }
```

### `AppendEntries`
```json
{ "type": "AppendEntries", "src": "n1", "dst": "n0", "term": 2,
  "leaderId": "n1", "prevLogIndex": 2, "prevLogTerm": 1,
  "entries": [{ "term": 2, "index": 3, "command": "set x=1" }],
  "leaderCommit": 2 }
```

### `AppendEntriesReply`
```json
{ "type": "AppendEntriesReply", "src": "n0", "dst": "n1", "term": 2,
  "success": true, "matchIndex": 3, "conflictTerm": -1, "conflictIndex": -1 }
```

`conflictTerm` / `conflictIndex` carry the §5.3 fast-backtracking hint when
`success` is `false`; they are `-1` when unused.

## Scenario spec (driver → Python `scenario_runner`)

```json
{
  "nodes": 3, "seed": 5, "electionMin": 10, "electionMax": 20,
  "heartbeat": 3, "minLatency": 1, "maxLatency": 1,
  "steps": [
    { "action": "run", "ticks": 40 },
    { "action": "submit", "command": "set x=1" },
    { "action": "submit_to", "node": "n1", "command": "set y=2" },
    { "action": "isolate", "node": "n0" },
    { "action": "partition", "groups": [["n0","n1"], ["n2"]] },
    { "action": "heal" },
    { "action": "snapshot" }
  ]
}
```

## Cluster state (Python `scenario_runner` → driver)

```json
{
  "final": {
    "tick": 80,
    "nodes": {
      "n0": {
        "id": "n0", "role": "leader", "leaderId": "n0",
        "persistent": { "currentTerm": 1, "votedFor": "n0",
          "log": [{ "term": 1, "index": 1, "command": "set x=1" }] },
        "volatile": { "commitIndex": 1, "lastApplied": 0,
          "nextIndex": { "n1": 2, "n2": 2 },
          "matchIndex": { "n1": 1, "n2": 1 } },
        "electionTimeout": 15, "electionElapsed": 0
      }
    }
  },
  "results": [null, 1, 2, null]
}
```

`log` omits the index-0 sentinel; real entries are 1-based via their `index`
field. `results` holds the per-step return values (e.g. the assigned log index
from a `submit`).
