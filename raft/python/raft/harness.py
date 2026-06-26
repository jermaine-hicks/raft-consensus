"""Test/scenario harness: build clusters and replay scripted scenarios.

This module is shared by the Python tests and by the JSON scenario runner
(``scenario_runner.py``) that the TypeScript simulator shells out to. A
scenario is a list of steps expressed as plain dicts so it round-trips
through JSON cleanly.
"""

from __future__ import annotations

import random
from typing import Any, Callable, Optional

from .network import Network, Partition
from .node import NodeConfig, RaftNode


def make_rng(seed: int) -> Callable[[int, int], int]:
    """A seeded election-timeout sampler shared by all nodes deterministically.

    Each node gets its own offset so that timeouts differ between nodes (which
    is what lets a single candidate win) while remaining reproducible.
    """
    base = random.Random(seed)

    def sampler(lo: int, hi: int) -> int:
        return base.randint(lo, hi)

    return sampler


def build_cluster(
    n: int,
    *,
    seed: int = 1,
    election_min: int = 10,
    election_max: int = 20,
    heartbeat: int = 3,
    min_latency: int = 1,
    max_latency: int = 1,
) -> Network:
    """Create an ``n``-node cluster wired into a deterministic network."""
    ids = [f"n{i}" for i in range(n)]
    nodes: list[RaftNode] = []
    for i, node_id in enumerate(ids):
        peers = [p for p in ids if p != node_id]
        config = NodeConfig(
            node_id=node_id,
            peers=peers,
            election_timeout_min=election_min,
            election_timeout_max=election_max,
            heartbeat_interval=heartbeat,
        )
        # Distinct seed per node so timeouts stagger.
        nodes.append(RaftNode(config, rng=make_rng(seed + i * 7919)))
    return Network(
        nodes, seed=seed, min_latency=min_latency, max_latency=max_latency
    )


def elect_stable_leader(net: Network, *, max_ticks: int = 500) -> Optional[RaftNode]:
    """Run until exactly one leader exists and has sent a heartbeat round."""
    net.run_until(lambda n: n.leader() is not None, max_ticks=max_ticks)
    leader = net.leader()
    if leader is None:
        return None
    # Let heartbeats settle so followers learn the leader.
    net.run(net.nodes[leader.id].config.heartbeat_interval + 2)
    return net.leader()


def apply_step(net: Network, step: dict[str, Any]) -> Any:
    """Apply a single scenario step. Returns a JSON-able result, if any."""
    action = step["action"]
    if action == "run":
        net.run(step["ticks"])
        return None
    if action == "submit":
        return net.submit(step["command"])
    if action == "submit_to":
        node = net.nodes[step["node"]]
        return node.submit(step["command"])
    if action == "isolate":
        net.isolate(step["node"])
        return None
    if action == "partition":
        groups = [set(g) for g in step["groups"]]
        net.set_partition(Partition(groups=groups))
        return None
    if action == "heal":
        net.heal()
        return None
    if action == "snapshot":
        return net.to_json()
    raise ValueError(f"unknown scenario action: {action!r}")


def run_scenario(spec: dict[str, Any]) -> dict[str, Any]:
    """Run a full scenario spec and return the final state + step results."""
    net = build_cluster(
        spec.get("nodes", 3),
        seed=spec.get("seed", 1),
        election_min=spec.get("electionMin", 10),
        election_max=spec.get("electionMax", 20),
        heartbeat=spec.get("heartbeat", 3),
        min_latency=spec.get("minLatency", 1),
        max_latency=spec.get("maxLatency", 1),
    )
    results: list[Any] = []
    for step in spec.get("steps", []):
        results.append(apply_step(net, step))
    return {"final": net.to_json(), "results": results}
