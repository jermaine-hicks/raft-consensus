"""The :class:`RaftNode` state machine.

A node is a pure-ish reducer: feed it a clock tick or an inbound RPC message
and it mutates its own state and returns a list of outbound messages. It
never touches the wire directly, which is what makes the whole system
deterministic and unit-testable.

The implementation follows the figure-2 spec of the Raft paper closely. The
safety-critical pieces are:

* the *up-to-date* test used to grant votes (§5.4.1, election restriction),
* the AppendEntries consistency check (§5.3),
* commit-index advancement, which a leader may only do for entries from its
  *own* term (§5.4.2), and
* the universal rule "if RPC term > currentTerm, step down" (§5.1).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from .messages import (
    AppendEntries,
    AppendEntriesReply,
    Message,
    RequestVote,
    RequestVoteReply,
)
from .types import LogEntry, PersistentState, Role, VolatileState


@dataclass
class NodeConfig:
    """Per-node tuning knobs.

    Timeouts are expressed in abstract "ticks". The simulator decides what a
    tick means; tests typically use 1 tick == 1 logical step.
    """

    node_id: str
    peers: list[str]
    election_timeout_min: int = 10
    election_timeout_max: int = 20
    heartbeat_interval: int = 5

    def quorum(self) -> int:
        """Number of nodes (including self) needed for a majority."""
        return (len(self.peers) + 1) // 2 + 1


class RaftNode:
    """A single Raft server."""

    def __init__(
        self,
        config: NodeConfig,
        *,
        rng: Optional[Callable[[int, int], int]] = None,
        persistent: Optional[PersistentState] = None,
    ) -> None:
        self.config = config
        self.id = config.node_id
        self.role = Role.FOLLOWER
        self.persistent = persistent or PersistentState()
        self.volatile = VolatileState()
        self.leader_id: Optional[str] = None

        # Injected randomness so election timeouts are reproducible. Defaults
        # to the midpoint, which is deterministic but boring; tests pass a
        # seeded rng.
        self._rng = rng or (lambda lo, hi: (lo + hi) // 2)

        # Election/heartbeat clocks, measured in ticks since last reset.
        self._election_elapsed = 0
        self._heartbeat_elapsed = 0
        self._election_timeout = self._sample_election_timeout()

        # Votes received this term while a candidate.
        self._votes: set[str] = set()

    # ------------------------------------------------------------------ #
    # Helpers
    # ------------------------------------------------------------------ #
    def _sample_election_timeout(self) -> int:
        return self._rng(
            self.config.election_timeout_min, self.config.election_timeout_max
        )

    def _reset_election_timer(self) -> None:
        self._election_elapsed = 0
        self._election_timeout = self._sample_election_timeout()

    def _last_log_index(self) -> int:
        return self.persistent.last_log_index()

    def _last_log_term(self) -> int:
        return self.persistent.last_log_term()

    def _step_down(self, term: int) -> None:
        """Revert to follower for a newly observed higher term."""
        self.persistent.current_term = term
        self.persistent.voted_for = None
        self.role = Role.FOLLOWER
        self._votes.clear()

    # ------------------------------------------------------------------ #
    # Election restriction (§5.4.1)
    # ------------------------------------------------------------------ #
    def _candidate_log_is_up_to_date(
        self, last_log_term: int, last_log_index: int
    ) -> bool:
        """Return True iff a candidate's log is at least as up-to-date as ours.

        Raft defines "up-to-date" by comparing the last entries: the log with
        the later term wins; if the terms tie, the longer log wins. A voter
        only grants its vote when the candidate is at least as up-to-date.
        """
        my_term = self._last_log_term()
        my_index = self._last_log_index()
        if last_log_term != my_term:
            return last_log_term > my_term
        return last_log_index >= my_index

    # ------------------------------------------------------------------ #
    # Tick: drive the clocks
    # ------------------------------------------------------------------ #
    def tick(self) -> list[Message]:
        """Advance time by one tick and emit any resulting messages."""
        if self.role == Role.LEADER:
            self._heartbeat_elapsed += 1
            if self._heartbeat_elapsed >= self.config.heartbeat_interval:
                self._heartbeat_elapsed = 0
                return self._broadcast_append_entries()
            return []

        # Follower or candidate: count toward an election timeout.
        self._election_elapsed += 1
        if self._election_elapsed >= self._election_timeout:
            return self._start_election()
        return []

    # ------------------------------------------------------------------ #
    # Becoming a candidate
    # ------------------------------------------------------------------ #
    def _start_election(self) -> list[Message]:
        self.role = Role.CANDIDATE
        self.persistent.current_term += 1
        self.persistent.voted_for = self.id
        self.leader_id = None
        self._votes = {self.id}
        self._reset_election_timer()

        out: list[Message] = []
        for peer in self.config.peers:
            out.append(
                RequestVote(
                    src=self.id,
                    dst=peer,
                    term=self.persistent.current_term,
                    candidate_id=self.id,
                    last_log_index=self._last_log_index(),
                    last_log_term=self._last_log_term(),
                )
            )
        return out

    def _become_leader(self) -> list[Message]:
        self.role = Role.LEADER
        self.leader_id = self.id
        next_idx = self._last_log_index() + 1
        self.volatile.next_index = {p: next_idx for p in self.config.peers}
        self.volatile.match_index = {p: 0 for p in self.config.peers}
        self._heartbeat_elapsed = 0
        # Immediately assert leadership with an empty AppendEntries round.
        return self._broadcast_append_entries()

    # ------------------------------------------------------------------ #
    # RequestVote handling
    # ------------------------------------------------------------------ #
    def _handle_request_vote(self, msg: RequestVote) -> list[Message]:
        if msg.term > self.persistent.current_term:
            self._step_down(msg.term)

        grant = False
        if msg.term == self.persistent.current_term:
            already = self.persistent.voted_for
            free_to_vote = already is None or already == msg.candidate_id
            if free_to_vote and self._candidate_log_is_up_to_date(
                msg.last_log_term, msg.last_log_index
            ):
                grant = True
                self.persistent.voted_for = msg.candidate_id
                # Granting a vote is "hearing from a leader-to-be": reset the
                # timer so we don't immediately start a competing election.
                self._reset_election_timer()

        return [
            RequestVoteReply(
                src=self.id,
                dst=msg.src,
                term=self.persistent.current_term,
                vote_granted=grant,
            )
        ]

    def _handle_request_vote_reply(self, msg: RequestVoteReply) -> list[Message]:
        if msg.term > self.persistent.current_term:
            self._step_down(msg.term)
            return []
        if self.role != Role.CANDIDATE or msg.term != self.persistent.current_term:
            return []
        if msg.vote_granted:
            self._votes.add(msg.src)
            if len(self._votes) >= self.config.quorum():
                return self._become_leader()
        return []

    # ------------------------------------------------------------------ #
    # AppendEntries handling
    # ------------------------------------------------------------------ #
    def _broadcast_append_entries(self) -> list[Message]:
        out: list[Message] = []
        for peer in self.config.peers:
            out.append(self._make_append_entries(peer))
        return out

    def _make_append_entries(self, peer: str) -> AppendEntries:
        next_idx = self.volatile.next_index.get(peer, self._last_log_index() + 1)
        prev_index = next_idx - 1
        prev_term = self.persistent.term_at(prev_index)
        entries = list(self.persistent.log[next_idx:])
        return AppendEntries(
            src=self.id,
            dst=peer,
            term=self.persistent.current_term,
            leader_id=self.id,
            prev_log_index=prev_index,
            prev_log_term=prev_term,
            entries=entries,
            leader_commit=self.volatile.commit_index,
        )

    def _handle_append_entries(self, msg: AppendEntries) -> list[Message]:
        # Reply false if the leader's term is stale (§5.1).
        if msg.term < self.persistent.current_term:
            return [self._append_reply(msg, success=False, match_index=0)]

        if msg.term > self.persistent.current_term:
            self._step_down(msg.term)

        # Same-or-newer term: recognise the sender as the current leader.
        self.role = Role.FOLLOWER
        self.leader_id = msg.leader_id
        self._reset_election_timer()

        # Consistency check (§5.3): our log must contain an entry at
        # prevLogIndex whose term matches prevLogTerm.
        if msg.prev_log_index > self._last_log_index():
            # We are missing entries: tell the leader where our log ends.
            return [
                self._append_reply(
                    msg,
                    success=False,
                    match_index=0,
                    conflict_index=self._last_log_index() + 1,
                    conflict_term=-1,
                )
            ]

        local_prev_term = self.persistent.term_at(msg.prev_log_index)
        if local_prev_term != msg.prev_log_term:
            # Term conflict at prevLogIndex: report the conflicting term and
            # the first index of that term for fast backtracking.
            conflict_term = local_prev_term
            idx = msg.prev_log_index
            while idx > 0 and self.persistent.term_at(idx) == conflict_term:
                idx -= 1
            return [
                self._append_reply(
                    msg,
                    success=False,
                    match_index=0,
                    conflict_index=idx + 1,
                    conflict_term=conflict_term,
                )
            ]

        # The logs agree up to prevLogIndex. Splice in the new entries,
        # truncating only on a genuine conflict (§5.3): never delete entries
        # that already match, to avoid clobbering committed history.
        index = msg.prev_log_index
        for entry in msg.entries:
            index += 1
            existing = self.persistent.entry_at(index)
            if existing is None:
                self.persistent.log.append(entry)
            elif existing.term != entry.term:
                # Conflict: drop this entry and everything after it, then take
                # the leader's version.
                del self.persistent.log[index:]
                self.persistent.log.append(entry)
            # else: identical entry already present, leave it untouched.

        # Advance commit index toward the leader's, bounded by what we now
        # actually hold (§5.3).
        if msg.leader_commit > self.volatile.commit_index:
            self.volatile.commit_index = min(
                msg.leader_commit, self._last_log_index()
            )

        match_index = msg.prev_log_index + len(msg.entries)
        return [self._append_reply(msg, success=True, match_index=match_index)]

    def _handle_append_entries_reply(self, msg: AppendEntriesReply) -> list[Message]:
        if msg.term > self.persistent.current_term:
            self._step_down(msg.term)
            return []
        if self.role != Role.LEADER or msg.term != self.persistent.current_term:
            return []

        if msg.success:
            self.volatile.match_index[msg.src] = max(
                self.volatile.match_index.get(msg.src, 0), msg.match_index
            )
            self.volatile.next_index[msg.src] = self.volatile.match_index[msg.src] + 1
            self._maybe_advance_commit_index()
            return []

        # Failure: back the follower's nextIndex up using the conflict hint.
        if msg.conflict_term >= 0:
            # Find the last index in our log with conflict_term.
            last_with_term = -1
            for i in range(self._last_log_index(), 0, -1):
                if self.persistent.term_at(i) == msg.conflict_term:
                    last_with_term = i
                    break
            if last_with_term >= 0:
                self.volatile.next_index[msg.src] = last_with_term + 1
            else:
                self.volatile.next_index[msg.src] = max(1, msg.conflict_index)
        else:
            self.volatile.next_index[msg.src] = max(1, msg.conflict_index)

        # Retry replication immediately with the corrected nextIndex.
        return [self._make_append_entries(msg.src)]

    def _maybe_advance_commit_index(self) -> None:
        """Advance commitIndex to the highest index replicated on a majority.

        Critically (§5.4.2), a leader may only *count* an index as committed
        once it has replicated an entry **from its own current term** at that
        index. Committing an entry from an earlier term solely on replication
        count is the classic Raft safety hole (figure 8) and is forbidden
        here.
        """
        last = self._last_log_index()
        # Walk down from the end; the first index that satisfies the majority
        # and the current-term rule is the new commit index.
        for n in range(last, self.volatile.commit_index, -1):
            # §5.4.2 commit restriction: a leader may only count an index as
            # committed by replica count when the entry at that index is from
            # its OWN current term. An entry from an earlier term can still be
            # overwritten by a future leader (Figure 8), so it must not anchor
            # a commit on its own.
            if self.persistent.term_at(n) != self.persistent.current_term:
                continue
            count = 1  # count self
            for peer in self.config.peers:
                if self.volatile.match_index.get(peer, 0) >= n:
                    count += 1
            if count >= self.config.quorum():
                self.volatile.commit_index = n
                break

    # ------------------------------------------------------------------ #
    # Client / leader API
    # ------------------------------------------------------------------ #
    def submit(self, command: Any) -> Optional[int]:
        """Append a client command if leader. Returns the entry index or None."""
        if self.role != Role.LEADER:
            return None
        index = self._last_log_index() + 1
        self.persistent.log.append(
            LogEntry(term=self.persistent.current_term, index=index, command=command)
        )
        # A single-node cluster commits immediately.
        self._maybe_advance_commit_index()
        return index

    # ------------------------------------------------------------------ #
    # Dispatch + reply construction
    # ------------------------------------------------------------------ #
    def _append_reply(
        self,
        msg: AppendEntries,
        *,
        success: bool,
        match_index: int,
        conflict_index: int = -1,
        conflict_term: int = -1,
    ) -> AppendEntriesReply:
        return AppendEntriesReply(
            src=self.id,
            dst=msg.src,
            term=self.persistent.current_term,
            success=success,
            match_index=match_index,
            conflict_index=conflict_index,
            conflict_term=conflict_term,
        )

    def step(self, msg: Message) -> list[Message]:
        """Handle one inbound message, returning outbound messages."""
        if isinstance(msg, RequestVote):
            return self._handle_request_vote(msg)
        if isinstance(msg, RequestVoteReply):
            return self._handle_request_vote_reply(msg)
        if isinstance(msg, AppendEntries):
            return self._handle_append_entries(msg)
        if isinstance(msg, AppendEntriesReply):
            return self._handle_append_entries_reply(msg)
        raise TypeError(f"unknown message: {msg!r}")

    # ------------------------------------------------------------------ #
    # Introspection (exported to JSON for the TS simulator)
    # ------------------------------------------------------------------ #
    def committed_commands(self) -> list[Any]:
        """Commands in committed log positions, in order."""
        return [
            self.persistent.log[i].command
            for i in range(1, self.volatile.commit_index + 1)
        ]

    def to_json(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "role": str(self.role),
            "leaderId": self.leader_id,
            "persistent": self.persistent.to_json(),
            "volatile": self.volatile.to_json(),
            "electionTimeout": self._election_timeout,
            "electionElapsed": self._election_elapsed,
        }
