"""Figure-8 commit-restriction regression (§5.4.2).

This is the subtle Raft safety rule that prevents a leader from considering an
entry committed merely because it is stored on a majority of servers. A leader
may ONLY advance its commit index to an index ``N`` when the entry at ``N`` was
created in the leader's *current* term. Counting replicas of an *older*-term
entry and committing on that basis is the bug Raft's authors call out in
Figure 8: such an entry can still be overwritten by a future leader, so
committing it would violate State Machine Safety.

The test constructs the Figure-8 configuration directly so it is fully
deterministic and isolates the commit rule from election timing.
"""

from raft.node import NodeConfig, RaftNode
from raft.types import LogEntry, PersistentState, Role


def _leader_with_log(node_id, peers, entries, current_term):
    log = [LogEntry(term=0, index=0, command=None)]
    for term, index in entries:
        log.append(LogEntry(term=term, index=index, command=f"e{index}"))
    state = PersistentState(current_term=current_term, log=log)
    cfg = NodeConfig(node_id=node_id, peers=peers)
    node = RaftNode(cfg, persistent=state)
    node.role = Role.LEADER
    node.leader_id = node_id
    node.volatile.next_index = {p: node.persistent.last_log_index() + 1 for p in peers}
    node.volatile.match_index = {p: 0 for p in peers}
    return node


def test_leader_must_not_commit_old_term_entry_on_replica_count_alone():
    """The crux of Figure 8.

    Cluster of 5: S1 is leader in term 4. Its log is:
        index: 1   2
        term:  1   2
    The term-2 entry at index 2 is replicated to a majority (S1, S2, S3) but
    was created in an *earlier* term (2), while the current term is 4. Raft
    forbids marking index 2 committed on replica count alone, because a later
    leader carrying a different term-3 entry could still overwrite it.

    Correct behaviour: commit_index stays 0 until a *current-term* (term 4)
    entry is replicated to a majority.
    """
    peers = ["S2", "S3", "S4", "S5"]
    leader = _leader_with_log("S1", peers, [(1, 1), (2, 2)], current_term=4)

    # Index 2 (term 2) is replicated on a majority: S1 + S2 + S3.
    leader.volatile.match_index["S2"] = 2
    leader.volatile.match_index["S3"] = 2

    leader._maybe_advance_commit_index()

    # An old-term entry must NOT be committed just because a majority holds it.
    assert leader.volatile.commit_index == 0, (
        "leader committed an entry from a previous term on replica count "
        "alone — violates the Figure-8 commit restriction (§5.4.2)"
    )


def test_leader_commits_old_entry_indirectly_via_current_term_entry():
    """Once a current-term entry commits, earlier entries commit with it.

    Same setup, but now the leader has appended a term-4 entry at index 3 and
    replicated it to a majority. Committing index 3 (current term) also makes
    index 2 committed by the Log Matching Property. This confirms the rule is
    a *restriction*, not a refusal to ever commit older entries.
    """
    peers = ["S2", "S3", "S4", "S5"]
    leader = _leader_with_log(
        "S1", peers, [(1, 1), (2, 2), (4, 3)], current_term=4
    )
    # Term-4 entry at index 3 replicated to a majority (S1 + S2 + S3).
    leader.volatile.match_index["S2"] = 3
    leader.volatile.match_index["S3"] = 3

    leader._maybe_advance_commit_index()

    # Index 3 is current-term + majority -> commit advances to 3, which also
    # implicitly commits index 2.
    assert leader.volatile.commit_index == 3
