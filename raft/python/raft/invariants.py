"""Runtime invariant checks over a live :class:`~raft.network.Network`.

These mirror the global Raft safety properties asserted by the TypeScript
simulator, but operate directly on Python objects so the soak/property tests
can check them after every step without serializing to JSON. Each function
returns a list of human-readable violation strings (empty == healthy).
"""

from __future__ import annotations

import json
from typing import Any

from .network import Network
from .types import Role


def election_safety(net: Network) -> list[str]:
    """At most one leader per term."""
    by_term: dict[int, list[str]] = {}
    for node in net.nodes.values():
        if node.role == Role.LEADER:
            by_term.setdefault(node.persistent.current_term, []).append(node.id)
    violations = []
    for term, ids in by_term.items():
        if len(ids) > 1:
            violations.append(f"term {term} has multiple leaders: {sorted(ids)}")
    return violations


def leader_append_only(net: Network, history: dict[Any, list[Any]]) -> list[str]:
    """Within a single leadership term, a leader only appends to its own log.

    The Leader Append-Only property (§5.3) holds for the *duration of one
    term*: while a server is leader for term T it never deletes or overwrites
    entries. Across a leadership gap (step down, a new leader truncates this
    node's tail, then it is re-elected in a later term) the log may legally
    differ, so history is keyed by ``(node_id, term)`` and a fresh term starts
    a fresh baseline.

    ``history`` is mutated in place.
    """
    violations = []
    for node in net.nodes.values():
        if node.role != Role.LEADER:
            continue
        key = (node.id, node.persistent.current_term)
        current = [
            (e.term, e.index, _norm(e.command)) for e in node.persistent.log
        ]
        prev = history.get(key)
        if prev is not None:
            # Every entry seen earlier in this same term must still be present
            # unchanged, and the log may only have grown.
            if len(current) < len(prev):
                violations.append(
                    f"leader {node.id} (term {node.persistent.current_term}) "
                    f"shrank its own log from {len(prev)} to {len(current)}"
                )
            for i, entry in enumerate(prev):
                if i < len(current) and current[i] != entry:
                    violations.append(
                        f"leader {node.id} (term {node.persistent.current_term}) "
                        f"mutated its own log at position {i}: {entry} -> "
                        f"{current[i]}"
                    )
        history[key] = current
    return violations


def log_matching(net: Network) -> list[str]:
    """Same index+term across two logs implies identical command."""
    nodes = list(net.nodes.values())
    violations = []
    for i in range(len(nodes)):
        for j in range(i + 1, len(nodes)):
            a, b = nodes[i], nodes[j]
            a_by_index = {e.index: e for e in a.persistent.log}
            for eb in b.persistent.log:
                ea = a_by_index.get(eb.index)
                if ea and ea.term == eb.term and _norm(ea.command) != _norm(
                    eb.command
                ):
                    violations.append(
                        f"index {eb.index} term {eb.term}: {a.id} and {b.id} "
                        f"disagree on command"
                    )
    return violations


def committed_consistency(net: Network) -> list[str]:
    """No two nodes commit different commands at the same index."""
    committed: dict[int, tuple[Any, str]] = {}
    violations = []
    for node in net.nodes.values():
        ci = node.volatile.commit_index
        for entry in node.persistent.log:
            if entry.index == 0 or entry.index > ci:
                continue
            seen = committed.get(entry.index)
            norm = _norm(entry.command)
            if seen is None:
                committed[entry.index] = (norm, node.id)
            elif seen[0] != norm:
                violations.append(
                    f"index {entry.index}: {seen[1]} committed {seen[0]!r} "
                    f"but {node.id} committed {norm!r}"
                )
    return violations


def commit_index_bounded(net: Network) -> list[str]:
    """commitIndex must never exceed a node's own last log index."""
    violations = []
    for node in net.nodes.values():
        if node.volatile.commit_index > node.persistent.last_log_index():
            violations.append(
                f"{node.id} commitIndex {node.volatile.commit_index} > "
                f"lastLogIndex {node.persistent.last_log_index()}"
            )
    return violations


def all_invariants(net: Network) -> list[str]:
    """Run every stateless invariant and concatenate violations."""
    out: list[str] = []
    out += election_safety(net)
    out += log_matching(net)
    out += committed_consistency(net)
    out += commit_index_bounded(net)
    return out


def _norm(command: Any) -> Any:
    """Stable form for command comparison (handles unhashable payloads)."""
    try:
        return json.dumps(command, sort_keys=True)
    except (TypeError, ValueError):
        return repr(command)
