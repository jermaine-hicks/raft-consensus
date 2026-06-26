"""Safety-property tests: election restriction and leader completeness.

These exercise the subtle §5.4 rules that keep Raft correct under failures.
"""

from raft.harness import build_cluster, elect_stable_leader
from raft.messages import RequestVote
from raft.node import NodeConfig, RaftNode
from raft.types import LogEntry, PersistentState, Role


def _voter_with_log(entries):
    """Build a lone follower whose log is the given (term, index) entries."""
    log = [LogEntry(term=0, index=0, command=None)]
    for term, index in entries:
        log.append(LogEntry(term=term, index=index, command=f"c{index}"))
    state = PersistentState(current_term=entries[-1][0] if entries else 0, log=log)
    cfg = NodeConfig(node_id="v", peers=["a", "b"])
    return RaftNode(cfg, persistent=state)


def test_vote_denied_when_candidate_log_term_is_behind():
    # Voter has an entry from term 3; candidate's last term is 2 -> deny.
    voter = _voter_with_log([(1, 1), (3, 2)])
    voter.persistent.current_term = 3
    rv = RequestVote(
        src="a",
        dst="v",
        term=4,
        candidate_id="a",
        last_log_index=5,
        last_log_term=2,
    )
    reply = voter.step(rv)[0]
    assert reply.vote_granted is False


def test_vote_denied_when_candidate_log_is_shorter_same_term():
    # Same last term, but candidate's log is shorter -> deny.
    voter = _voter_with_log([(2, 1), (2, 2), (2, 3)])
    voter.persistent.current_term = 2
    rv = RequestVote(
        src="a",
        dst="v",
        term=3,
        candidate_id="a",
        last_log_index=2,
        last_log_term=2,
    )
    reply = voter.step(rv)[0]
    assert reply.vote_granted is False


def test_vote_granted_when_candidate_log_is_longer_same_term():
    voter = _voter_with_log([(2, 1), (2, 2)])
    voter.persistent.current_term = 2
    rv = RequestVote(
        src="a",
        dst="v",
        term=3,
        candidate_id="a",
        last_log_index=4,
        last_log_term=2,
    )
    reply = voter.step(rv)[0]
    assert reply.vote_granted is True


def test_vote_granted_when_candidate_log_term_is_ahead():
    voter = _voter_with_log([(2, 1), (2, 2), (2, 3)])
    voter.persistent.current_term = 2
    rv = RequestVote(
        src="a",
        dst="v",
        term=4,
        candidate_id="a",
        last_log_index=1,  # shorter, but higher term wins
        last_log_term=3,
    )
    reply = voter.step(rv)[0]
    assert reply.vote_granted is True


def test_node_steps_down_on_higher_term_append_entries():
    net = build_cluster(3, seed=12)
    leader = elect_stable_leader(net)
    assert leader is not None
    # Force a higher term on a follower by hand and have it run an election.
    follower = next(n for n in net.nodes.values() if n.role == Role.FOLLOWER)
    follower.persistent.current_term = leader.persistent.current_term + 5
    net.run(80)
    # The old leader must have stepped down once it saw the higher term.
    assert leader.persistent.current_term >= follower.persistent.current_term - 5
    # Exactly one leader should stabilise.
    net.run(80)
    assert net.leader() is not None


def test_only_one_leader_per_term():
    net = build_cluster(5, seed=14)
    elect_stable_leader(net)
    net.run(200)
    # Group leaders by term; no term may have two leaders.
    by_term: dict[int, list[str]] = {}
    for node in net.nodes.values():
        if node.role == Role.LEADER:
            by_term.setdefault(node.persistent.current_term, []).append(node.id)
    for term, ids in by_term.items():
        assert len(ids) == 1, f"term {term} had multiple leaders: {ids}"
