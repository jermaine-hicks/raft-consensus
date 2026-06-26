"""End-to-end integration scenarios that assert global safety invariants.

These drive realistic cluster lifecycles — election, replication, leader
failover, partition + heal, follower catch-up — and check the reusable
invariants from :mod:`raft.invariants` after each phase. They are intentionally
*ordinary* Raft workloads (no hand-constructed pathological log states), so
they exercise the protocol broadly while staying deterministic.
"""

from raft.harness import build_cluster, elect_stable_leader
from raft.invariants import (
    all_invariants,
    committed_consistency,
    election_safety,
    log_matching,
)
from raft.network import Partition


def _assert_healthy(net):
    assert election_safety(net) == []
    assert log_matching(net) == []
    assert committed_consistency(net) == []


def test_full_lifecycle_single_leader_and_replication():
    net = build_cluster(5, seed=101)
    leader = elect_stable_leader(net)
    assert leader is not None
    _assert_healthy(net)

    for i in range(6):
        net.submit(f"op{i}")
        net.run(8)
    net.run(60)

    _assert_healthy(net)
    # All committed prefixes are prefixes of the leader's committed log.
    lead = net.leader()
    assert lead is not None
    leader_committed = lead.committed_commands()
    for node in net.nodes.values():
        c = node.committed_commands()
        assert leader_committed[: len(c)] == c


def test_leader_failover_preserves_committed_history():
    net = build_cluster(5, seed=202)
    leader = elect_stable_leader(net)
    assert leader is not None
    for i in range(4):
        net.submit(f"x{i}")
        net.run(6)
    net.run(40)
    committed_before = leader.committed_commands()
    assert committed_before  # something committed

    # Kill the leader; a new one must take over without losing committed ops.
    old_id = leader.id
    net.isolate(old_id)
    net.run_until(
        lambda n: any(
            x.role.value == "leader" and x.id != old_id for x in n.nodes.values()
        ),
        max_ticks=600,
    )
    net.run(80)
    new_leader = net.leader()
    assert new_leader is not None and new_leader.id != old_id

    # The new leader's committed log must contain the previously committed ops.
    new_committed = new_leader.committed_commands()
    assert new_committed[: len(committed_before)] == committed_before
    _assert_healthy(net)


def test_partition_then_heal_converges():
    net = build_cluster(5, seed=303)
    elect_stable_leader(net)
    net.submit("base")
    net.run(40)

    # 3/2 split; majority side keeps making progress.
    net.set_partition(Partition(groups=[{"n0", "n1", "n2"}, {"n3", "n4"}]))
    for i in range(5):
        net.submit(f"maj{i}")
        net.run(8)
    net.run(60)
    _assert_healthy(net)

    # Heal and converge; minority catches up, no divergence.
    net.heal()
    net.run(250)
    _assert_healthy(net)
    logs = [
        [e.command for e in n.persistent.log] for n in net.nodes.values()
    ]
    # After convergence every node should have the same log length.
    assert len({len(log) for log in logs}) == 1, logs


def test_repeated_failover_is_safe():
    net = build_cluster(5, seed=404)
    elect_stable_leader(net)
    for round_no in range(3):
        net.submit(f"r{round_no}")
        net.run(20)
        leader = net.leader()
        if leader is not None:
            net.isolate(leader.id)
            net.run(80)
            net.heal()
            net.run(80)
        assert all_invariants(net) == [], f"round {round_no}"
    net.heal()
    net.run(200)
    assert all_invariants(net) == []
