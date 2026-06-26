"""Raft consensus core.

A from-scratch, dependency-free implementation of the Raft consensus
algorithm focused on the *protocol* itself: persistent state, randomized
leader election, AppendEntries log replication, commit-index advancement,
and the term/leader safety rules from the Raft paper (Ongaro & Ousterhout,
"In Search of an Understandable Consensus Algorithm").

The implementation is intentionally side-effect free at the node level:
nodes consume RPC messages and emit RPC messages. All time is injected, so
behaviour is fully deterministic and reproducible for testing. The
:mod:`raft.network` module provides an in-process network that can drop,
delay, reorder, and partition messages.
"""

from .types import (
    Role,
    LogEntry,
    PersistentState,
    VolatileState,
)
from .messages import (
    Message,
    RequestVote,
    RequestVoteReply,
    AppendEntries,
    AppendEntriesReply,
    encode_message,
    decode_message,
)
from .node import RaftNode, NodeConfig
from .network import Network, Partition

__all__ = [
    "Role",
    "LogEntry",
    "PersistentState",
    "VolatileState",
    "Message",
    "RequestVote",
    "RequestVoteReply",
    "AppendEntries",
    "AppendEntriesReply",
    "encode_message",
    "decode_message",
    "RaftNode",
    "NodeConfig",
    "Network",
    "Partition",
]
