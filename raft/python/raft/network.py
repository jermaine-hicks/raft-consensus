"""A deterministic, in-process message network for driving Raft clusters.

The network owns the set of nodes, delivers messages between them, and drives
the global clock. It supports the faults that Raft must tolerate:

* **partitions** — bidirectional reachability is computed from a set of
  groups; nodes in different groups cannot exchange messages,
* **drops** — a per-link drop predicate,
* **delay / reorder** — messages carry a delivery tick and are dispatched in
  (tick, sequence) order, with optional jitter.

Everything is seeded, so a given scenario always replays identically. This is
what makes the regression test for the hidden bug reliable.
"""

from __future__ import annotations

import heapq
import random
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Optional

from .messages import Message
from .node import RaftNode


@dataclass
class Partition:
    """A static network partition described as a list of disjoint groups.

    Any node not named in a group is implicitly fully connected to everyone
    (it is placed in its own singleton group only if explicitly listed).
    """

    groups: list[set[str]]

    def reachable(self, a: str, b: str) -> bool:
        if a == b:
            return True
        ga = self._group_of(a)
        gb = self._group_of(b)
        if ga is None or gb is None:
            # Unpartitioned nodes can talk to everyone.
            return True
        return ga is gb

    def _group_of(self, node: str) -> Optional[set[str]]:
        for g in self.groups:
            if node in g:
                return g
        return None


@dataclass(order=True)
class _Scheduled:
    deliver_tick: int
    seq: int
    msg: Message = field(compare=False)


class Network:
    """Deterministic message bus + clock for a cluster of :class:`RaftNode`."""

    def __init__(
        self,
        nodes: Iterable[RaftNode],
        *,
        seed: int = 0,
        min_latency: int = 1,
        max_latency: int = 1,
    ) -> None:
        self.nodes: dict[str, RaftNode] = {n.id: n for n in nodes}
        self.tick_count = 0
        self._seq = 0
        self._queue: list[_Scheduled] = []
        self._rng = random.Random(seed)
        self.min_latency = min_latency
        self.max_latency = max_latency

        self.partition: Optional[Partition] = None
        self.drop_predicate: Optional[Callable[[Message], bool]] = None

        # Bookkeeping for assertions / debugging.
        self.delivered: list[Message] = []
        self.dropped: list[Message] = []

    # ------------------------------------------------------------------ #
    # Fault injection
    # ------------------------------------------------------------------ #
    def set_partition(self, partition: Optional[Partition]) -> None:
        self.partition = partition

    def heal(self) -> None:
        """Remove any active partition (full connectivity restored)."""
        self.partition = None

    def isolate(self, node_id: str) -> None:
        """Convenience: cut a single node off from the rest of the cluster."""
        others = {nid for nid in self.nodes if nid != node_id}
        self.partition = Partition(groups=[{node_id}, others])

    def set_drop_predicate(
        self, predicate: Optional[Callable[[Message], bool]]
    ) -> None:
        self.drop_predicate = predicate

    # ------------------------------------------------------------------ #
    # Delivery
    # ------------------------------------------------------------------ #
    def _can_deliver(self, msg: Message) -> bool:
        if self.partition is not None and not self.partition.reachable(
            msg.src, msg.dst
        ):
            return False
        if self.drop_predicate is not None and self.drop_predicate(msg):
            return False
        return True

    def _enqueue(self, msg: Message) -> None:
        if not self._can_deliver(msg):
            self.dropped.append(msg)
            return
        latency = self._rng.randint(self.min_latency, self.max_latency)
        self._seq += 1
        heapq.heappush(
            self._queue,
            _Scheduled(deliver_tick=self.tick_count + latency, seq=self._seq, msg=msg),
        )

    def _emit(self, outbound: list[Message]) -> None:
        for msg in outbound:
            self._enqueue(msg)

    # ------------------------------------------------------------------ #
    # Clock
    # ------------------------------------------------------------------ #
    def tick(self) -> None:
        """Advance one global tick: deliver due messages, then tick nodes.

        Order within a tick: deliver all messages scheduled for *this* tick
        (in deterministic (tick, seq) order), feeding any replies back into
        the queue, then deliver the per-node clock tick. This keeps election
        and replication progress moving without unbounded recursion.
        """
        self.tick_count += 1

        # Deliver everything due at or before the current tick.
        while self._queue and self._queue[0].deliver_tick <= self.tick_count:
            scheduled = heapq.heappop(self._queue)
            msg = scheduled.msg
            node = self.nodes.get(msg.dst)
            if node is None:
                continue
            # Re-check reachability at delivery time so a partition that went
            # up while the message was in flight still blocks it.
            if not self._can_deliver(msg):
                self.dropped.append(msg)
                continue
            self.delivered.append(msg)
            replies = node.step(msg)
            self._emit(replies)

        # Drive each node's clock.
        for node in self.nodes.values():
            self._emit(node.tick())

    def run(self, ticks: int) -> None:
        for _ in range(ticks):
            self.tick()

    def run_until(
        self, predicate: Callable[["Network"], bool], *, max_ticks: int = 1000
    ) -> bool:
        """Tick until ``predicate`` holds or ``max_ticks`` elapse.

        Returns True if the predicate became true, False on timeout.
        """
        for _ in range(max_ticks):
            if predicate(self):
                return True
            self.tick()
        return predicate(self)

    # ------------------------------------------------------------------ #
    # Cluster-level queries
    # ------------------------------------------------------------------ #
    def leaders(self) -> list[RaftNode]:
        from .types import Role

        return [n for n in self.nodes.values() if n.role == Role.LEADER]

    def leader(self) -> Optional[RaftNode]:
        """The unique leader in the highest term, if any.

        With more than one leader (e.g. a split brain mid-test), the one in
        the greatest term wins; ties return None to signal an unstable state.
        """
        leaders = self.leaders()
        if not leaders:
            return None
        leaders.sort(key=lambda n: n.persistent.current_term, reverse=True)
        if (
            len(leaders) > 1
            and leaders[0].persistent.current_term
            == leaders[1].persistent.current_term
        ):
            return None
        return leaders[0]

    def submit(self, command: Any) -> Optional[int]:
        """Submit a command to the current leader, if one exists."""
        leader = self.leader()
        if leader is None:
            return None
        return leader.submit(command)

    def to_json(self) -> dict[str, Any]:
        return {
            "tick": self.tick_count,
            "nodes": {nid: node.to_json() for nid, node in self.nodes.items()},
        }
