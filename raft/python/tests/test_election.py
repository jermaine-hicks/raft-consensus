"""Leader election tests (§5.2)."""

from raft.harness import build_cluster, elect_stable_leader
from raft.types import Role


def test_single_leader_elected_in_quiet_cluster():
    net = build_cluster(3, seed=2)
    leader = elect_stable_leader(net)
    assert leader is not None
    assert leader.role == Role.LEADER
    assert len(net.leaders()) == 1


def test_all_nodes_agree_on_term_after_election():
    net = build_cluster(5, seed=4)
    leader = elect_stable_leader(net)
    assert leader is not None
    term = leader.persistent.current_term
    # After heartbeats, all followers should be at the leader's term.
    net.run(20)
    for node in net.nodes.values():
        assert node.persistent.current_term == term


def test_followers_learn_leader_id():
    net = build_cluster(3, seed=7)
    leader = elect_stable_leader(net)
    assert leader is not None
    net.run(15)
    for node in net.nodes.values():
        if node.role == Role.FOLLOWER:
            assert node.leader_id == leader.id


def test_isolated_node_cannot_win_but_cluster_keeps_leader():
    net = build_cluster(3, seed=3)
    leader = elect_stable_leader(net)
    assert leader is not None
    # Isolate a follower; the majority partition keeps its leader.
    follower = next(n for n in net.nodes.values() if n.role == Role.FOLLOWER)
    net.isolate(follower.id)
    net.run(100)
    # The isolated node keeps bumping its term but never wins a majority.
    assert net.leader() is not None
    assert net.leader().id != follower.id


def test_election_after_leader_isolation():
    net = build_cluster(5, seed=11)
    leader = elect_stable_leader(net)
    assert leader is not None
    old_leader_id = leader.id
    net.isolate(old_leader_id)
    # A new leader should emerge from the majority partition.
    net.run_until(
        lambda n: any(
            x.role == Role.LEADER and x.id != old_leader_id for x in n.nodes.values()
        ),
        max_ticks=500,
    )
    new_leaders = [
        n for n in net.nodes.values() if n.role == Role.LEADER and n.id != old_leader_id
    ]
    assert new_leaders, "majority partition failed to elect a new leader"
    assert new_leaders[0].persistent.current_term > leader.persistent.current_term - 0
