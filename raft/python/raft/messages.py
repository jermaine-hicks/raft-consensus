"""Typed RPC messages and their JSON wire encoding.

The schema here is shared verbatim with the TypeScript simulator (see
``sim/src/messages.ts``). Every message carries ``src`` and ``dst`` node ids
and a ``term`` so the transport layer and the receiving node can apply the
universal Raft term rules uniformly.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Union

from .types import LogEntry


@dataclass
class RequestVote:
    """Candidate -> peers: "please vote for me in this term"."""

    src: str
    dst: str
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int
    type: str = field(default="RequestVote", init=False)

    def to_json(self) -> dict[str, Any]:
        return {
            "type": self.type,
            "src": self.src,
            "dst": self.dst,
            "term": self.term,
            "candidateId": self.candidate_id,
            "lastLogIndex": self.last_log_index,
            "lastLogTerm": self.last_log_term,
        }


@dataclass
class RequestVoteReply:
    """Peer -> candidate: grant or deny the vote."""

    src: str
    dst: str
    term: int
    vote_granted: bool
    type: str = field(default="RequestVoteReply", init=False)

    def to_json(self) -> dict[str, Any]:
        return {
            "type": self.type,
            "src": self.src,
            "dst": self.dst,
            "term": self.term,
            "voteGranted": self.vote_granted,
        }


@dataclass
class AppendEntries:
    """Leader -> followers: replicate entries and/or heartbeat."""

    src: str
    dst: str
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: list[LogEntry]
    leader_commit: int
    type: str = field(default="AppendEntries", init=False)

    def to_json(self) -> dict[str, Any]:
        return {
            "type": self.type,
            "src": self.src,
            "dst": self.dst,
            "term": self.term,
            "leaderId": self.leader_id,
            "prevLogIndex": self.prev_log_index,
            "prevLogTerm": self.prev_log_term,
            "entries": [e.to_json() for e in self.entries],
            "leaderCommit": self.leader_commit,
        }


@dataclass
class AppendEntriesReply:
    """Follower -> leader: success/fail plus accelerated-backtracking hints."""

    src: str
    dst: str
    term: int
    success: bool
    # Index of the last entry the follower now agrees on. Lets the leader set
    # match_index precisely instead of guessing.
    match_index: int
    # Conflict hint for fast log backtracking (the "optimization" from §5.3).
    conflict_term: int = -1
    conflict_index: int = -1
    type: str = field(default="AppendEntriesReply", init=False)

    def to_json(self) -> dict[str, Any]:
        return {
            "type": self.type,
            "src": self.src,
            "dst": self.dst,
            "term": self.term,
            "success": self.success,
            "matchIndex": self.match_index,
            "conflictTerm": self.conflict_term,
            "conflictIndex": self.conflict_index,
        }


Message = Union[RequestVote, RequestVoteReply, AppendEntries, AppendEntriesReply]


def encode_message(msg: Message) -> dict[str, Any]:
    """Serialize any message to its JSON-compatible dict form."""
    return msg.to_json()


def decode_message(obj: dict[str, Any]) -> Message:
    """Reconstruct a message from its JSON dict form."""
    kind = obj["type"]
    if kind == "RequestVote":
        return RequestVote(
            src=obj["src"],
            dst=obj["dst"],
            term=obj["term"],
            candidate_id=obj["candidateId"],
            last_log_index=obj["lastLogIndex"],
            last_log_term=obj["lastLogTerm"],
        )
    if kind == "RequestVoteReply":
        return RequestVoteReply(
            src=obj["src"],
            dst=obj["dst"],
            term=obj["term"],
            vote_granted=obj["voteGranted"],
        )
    if kind == "AppendEntries":
        return AppendEntries(
            src=obj["src"],
            dst=obj["dst"],
            term=obj["term"],
            leader_id=obj["leaderId"],
            prev_log_index=obj["prevLogIndex"],
            prev_log_term=obj["prevLogTerm"],
            entries=[LogEntry.from_json(e) for e in obj["entries"]],
            leader_commit=obj["leaderCommit"],
        )
    if kind == "AppendEntriesReply":
        return AppendEntriesReply(
            src=obj["src"],
            dst=obj["dst"],
            term=obj["term"],
            success=obj["success"],
            match_index=obj["matchIndex"],
            conflict_term=obj.get("conflictTerm", -1),
            conflict_index=obj.get("conflictIndex", -1),
        )
    raise ValueError(f"unknown message type: {kind!r}")
