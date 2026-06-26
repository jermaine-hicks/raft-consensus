"""Network/transport behaviour and message-codec round-trips."""

from raft.harness import build_cluster, elect_stable_leader
from raft.messages import (
    AppendEntries,
    AppendEntriesReply,
    RequestVote,
    RequestVoteReply,
    decode_message,
    encode_message,
)
from raft.network import Partition
from raft.types import LogEntry


def test_partition_blocks_cross_group_messages():
    p = Partition(groups=[{"a", "b"}, {"c"}])
    assert p.reachable("a", "b") is True
    assert p.reachable("a", "c") is False
    assert p.reachable("c", "a") is False
    assert p.reachable("c", "c") is True


def test_unlisted_nodes_are_fully_connected():
    p = Partition(groups=[{"a"}])
    # "b" and "c" are not in any group -> reachable to everyone.
    assert p.reachable("b", "c") is True
    assert p.reachable("a", "b") is True


def test_request_vote_round_trip():
    msg = RequestVote(
        src="a", dst="b", term=3, candidate_id="a", last_log_index=7, last_log_term=2
    )
    again = decode_message(encode_message(msg))
    assert again == msg


def test_append_entries_round_trip():
    msg = AppendEntries(
        src="l",
        dst="f",
        term=4,
        leader_id="l",
        prev_log_index=2,
        prev_log_term=3,
        entries=[LogEntry(term=4, index=3, command="x")],
        leader_commit=2,
    )
    again = decode_message(encode_message(msg))
    assert again == msg


def test_reply_round_trips():
    rvr = RequestVoteReply(src="b", dst="a", term=3, vote_granted=True)
    assert decode_message(encode_message(rvr)) == rvr
    aer = AppendEntriesReply(
        src="f", dst="l", term=4, success=False, match_index=0, conflict_index=3, conflict_term=2
    )
    assert decode_message(encode_message(aer)) == aer


def test_dropped_messages_are_recorded():
    net = build_cluster(3, seed=21)
    net.set_drop_predicate(lambda m: m.type == "RequestVote")
    net.run(60)
    # With all RequestVotes dropped no leader can ever form.
    assert net.leader() is None
    assert len(net.dropped) > 0


def test_cluster_state_serializes_to_json():
    net = build_cluster(3, seed=22)
    elect_stable_leader(net)
    blob = net.to_json()
    assert "nodes" in blob
    assert set(blob["nodes"].keys()) == set(net.nodes.keys())
    for node_json in blob["nodes"].values():
        assert "role" in node_json
        assert "persistent" in node_json
        assert "volatile" in node_json
