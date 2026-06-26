"""Log replication and commit-advancement tests (§5.3)."""

from raft.harness import build_cluster, elect_stable_leader


def test_command_replicates_to_all_followers():
    net = build_cluster(3, seed=5)
    leader = elect_stable_leader(net)
    assert leader is not None
    idx = leader.submit("set x=1")
    assert idx is not None
    net.run(30)
    for node in net.nodes.values():
        assert node.persistent.last_log_index() >= idx
        assert node.persistent.entry_at(idx).command == "set x=1"


def test_committed_entry_is_committed_on_majority():
    net = build_cluster(3, seed=6)
    leader = elect_stable_leader(net)
    assert leader is not None
    leader.submit("a")
    leader.submit("b")
    leader.submit("c")
    net.run(40)
    assert leader.volatile.commit_index >= 3
    assert leader.committed_commands()[:3] == ["a", "b", "c"]


def test_followers_apply_in_same_order():
    net = build_cluster(5, seed=8)
    leader = elect_stable_leader(net)
    assert leader is not None
    for cmd in ["x", "y", "z", "w"]:
        leader.submit(cmd)
    net.run(60)
    committed = [n.committed_commands() for n in net.nodes.values()]
    # Every node's committed prefix must be a prefix of the leader's.
    leader_committed = leader.committed_commands()
    for c in committed:
        assert leader_committed[: len(c)] == c


def test_lagging_follower_catches_up_via_backtracking():
    net = build_cluster(3, seed=9)
    leader = elect_stable_leader(net)
    assert leader is not None
    follower = next(n for n in net.nodes.values() if n.role != n.role.LEADER)
    # Isolate the follower while the leader makes progress.
    net.isolate(follower.id)
    for cmd in range(10):
        leader.submit(f"cmd{cmd}")
    net.run(40)
    # Heal and let the follower catch up.
    net.heal()
    net.run(120)
    assert follower.persistent.last_log_index() == leader.persistent.last_log_index()
    assert follower.committed_commands() == leader.committed_commands()


def test_commit_index_never_exceeds_last_log_index():
    net = build_cluster(3, seed=10)
    leader = elect_stable_leader(net)
    assert leader is not None
    leader.submit("only")
    net.run(30)
    for node in net.nodes.values():
        assert node.volatile.commit_index <= node.persistent.last_log_index()
