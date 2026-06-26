# ISSUE: a committed log entry can later "un-commit" / diverge after leader churn

## Symptom

Under specific failover timing, a follower that comes back from a partition
can end up with a **different command committed at a log index that an earlier
leader had already reported as committed**. In other words, the cluster
occasionally violates State Machine Safety: two nodes disagree on the command
at a committed index.

The failure is intermittent in end-to-end scenarios because it depends on the
exact interleaving of an old-term entry being replicated to a majority *just
before* a new leader with a competing entry takes over. It reproduces
**deterministically** in the focused regression test:

```
raft/python/tests/test_commit_restriction.py::
    test_leader_must_not_commit_old_term_entry_on_replica_count_alone
```

which currently fails:

```
AssertionError: leader committed an entry from a previous term on replica
count alone — violates the Figure-8 commit restriction (§5.4.2)
assert 2 == 0
```

## Expected

A leader's commit index should only advance to an index `N` once the entry at
`N` is safely committed per the Raft rules. An entry that a *future* leader
could still legally overwrite must never be treated as committed.

## Observed

The leader advances its commit index to cover an entry that can still be
overwritten by a subsequent leader, so downstream nodes can later apply a
different command at that same index.

## Notes

- Leader election, basic replication, partition heal, and follower catch-up
  all work; only this commit-advancement edge case is affected.
- The TypeScript simulator's broad invariant suite stays green — the bug needs
  the precise Figure-8 interleaving to surface, which the scripted scenarios
  don't hit. The Python regression test isolates it.
- The fix is small and lives entirely in the Python consensus core.
