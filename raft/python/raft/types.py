"""Core Raft data types: roles, log entries, and node state.

These types are deliberately plain dataclasses so they serialize cleanly to
the shared JSON schema consumed by the TypeScript cluster simulator.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass, field
from typing import Any, Optional


class Role(enum.Enum):
    """The three roles a Raft server can occupy at any moment."""

    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"

    def __str__(self) -> str:  # pragma: no cover - cosmetic
        return self.value


@dataclass(frozen=True)
class LogEntry:
    """A single replicated log entry.

    Attributes:
        term: The leader term in which the entry was created. This is the
            value that all log-matching and election-restriction comparisons
            are based on.
        index: 1-based position of the entry in the log. Index 0 is reserved
            as a sentinel ("the empty prefix") and never holds a real entry.
        command: The opaque state-machine command. The consensus core never
            interprets it.
    """

    term: int
    index: int
    command: Any = None

    def to_json(self) -> dict[str, Any]:
        return {"term": self.term, "index": self.index, "command": self.command}

    @staticmethod
    def from_json(obj: dict[str, Any]) -> "LogEntry":
        return LogEntry(term=obj["term"], index=obj["index"], command=obj.get("command"))


@dataclass
class PersistentState:
    """State that Raft requires to survive a crash/restart.

    In a production system this would be fsync'd before responding to any
    RPC. Here it lives in memory but is logically treated as durable: the
    node never relies on volatile state to make a safety decision.
    """

    current_term: int = 0
    voted_for: Optional[str] = None
    # log[0] is a sentinel entry with term 0, index 0. Real entries start at
    # index 1, which keeps the 1-based indexing of the paper while letting us
    # use ordinary Python list slicing.
    log: list[LogEntry] = field(default_factory=lambda: [LogEntry(term=0, index=0, command=None)])

    def last_log_index(self) -> int:
        return self.log[-1].index

    def last_log_term(self) -> int:
        return self.log[-1].term

    def entry_at(self, index: int) -> Optional[LogEntry]:
        """Return the entry at the given 1-based index, or None if absent."""
        if 0 <= index < len(self.log):
            return self.log[index]
        return None

    def term_at(self, index: int) -> int:
        """Term of the entry at ``index``; 0 for the sentinel / missing."""
        entry = self.entry_at(index)
        return entry.term if entry is not None else 0

    def to_json(self) -> dict[str, Any]:
        return {
            "currentTerm": self.current_term,
            "votedFor": self.voted_for,
            # Skip the sentinel when serializing for the wire / fixtures.
            "log": [e.to_json() for e in self.log[1:]],
        }

    @staticmethod
    def from_json(obj: dict[str, Any]) -> "PersistentState":
        log = [LogEntry(term=0, index=0, command=None)]
        for raw in obj.get("log", []):
            log.append(LogEntry.from_json(raw))
        return PersistentState(
            current_term=obj.get("currentTerm", 0),
            voted_for=obj.get("votedFor"),
            log=log,
        )


@dataclass
class VolatileState:
    """State that may be safely lost on restart and rebuilt."""

    commit_index: int = 0
    last_applied: int = 0
    # Leader-only bookkeeping, keyed by peer id. Reset on becoming leader.
    next_index: dict[str, int] = field(default_factory=dict)
    match_index: dict[str, int] = field(default_factory=dict)

    def to_json(self) -> dict[str, Any]:
        return {
            "commitIndex": self.commit_index,
            "lastApplied": self.last_applied,
            "nextIndex": dict(self.next_index),
            "matchIndex": dict(self.match_index),
        }
