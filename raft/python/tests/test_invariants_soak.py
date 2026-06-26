"""Randomized soak tests.

Run many seeded scenarios that inject partitions, isolations, drops, and
client submissions, asserting the global Raft safety invariants after every
step. Because all randomness is seeded, any failure is reproducible from its
seed. These tests would catch a wide class of safety regressions; the focused
Figure-8 regression in ``test_commit_restriction.py`` pins the specific one.
"""

import random

import pytest

from raft.harness import build_cluster
from raft.invariants import (
    all_invariants,
    leader_append_only,
)
from raft.network import Partition


def _random_partition(rng, ids):
    shuffled = list(ids)
    rng.shuffle(shuffled)
    cut = rng.randint(1, len(shuffled) - 1)
    return Partition(groups=[set(shuffled[:cut]), set(shuffled[cut:])])


@pytest.mark.parametrize("seed", list(range(0, 25)))
def test_random_scenarios_preserve_safety(seed):
    rng = random.Random(seed)
    n = rng.choice([3, 5])
    net = build_cluster(
        n,
        seed=seed,
        election_min=8,
        election_max=18,
        heartbeat=3,
        min_latency=1,
        max_latency=rng.choice([1, 2, 3]),
    )
    ids = list(net.nodes.keys())
    history: dict = {}

    counter = 0
    for _round in range(40):
        action = rng.random()
        if action < 0.45:
            net.run(rng.randint(2, 12))
        elif action < 0.65:
            counter += 1
            net.submit(f"cmd-{seed}-{counter}")
            net.run(rng.randint(1, 6))
        elif action < 0.80:
            net.isolate(rng.choice(ids))
            net.run(rng.randint(2, 10))
        elif action < 0.92:
            net.set_partition(_random_partition(rng, ids))
            net.run(rng.randint(2, 10))
        else:
            net.heal()
            net.run(rng.randint(2, 10))

        violations = all_invariants(net)
        violations += leader_append_only(net, history)
        assert not violations, (
            f"seed={seed} round={_round} invariant violations:\n  "
            + "\n  ".join(violations)
        )

    # Finally heal and let the cluster converge; safety must still hold.
    net.heal()
    net.run(200)
    assert not all_invariants(net), f"seed={seed} violated safety after heal"


@pytest.mark.parametrize("seed", [100, 200, 300, 400])
def test_progress_after_heal(seed):
    """Liveness-ish: after healing, a quiet cluster eventually has a leader."""
    net = build_cluster(5, seed=seed, election_min=8, election_max=18, heartbeat=3)
    net.run(40)
    net.set_partition(Partition(groups=[{"n0", "n1"}, {"n2", "n3", "n4"}]))
    net.run(120)
    net.heal()
    converged = net.run_until(lambda x: x.leader() is not None, max_ticks=600)
    assert converged, f"seed={seed} cluster failed to elect a leader after heal"
    assert not all_invariants(net)
