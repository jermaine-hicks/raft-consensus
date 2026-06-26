/**
 * Typed RPC message definitions — the TypeScript half of the shared JSON
 * schema. These mirror `raft/python/raft/messages.py` field-for-field. The
 * simulator never constructs raw RPCs itself (the Python core does that); the
 * types exist so scenario assertions over exported state are fully typed.
 */

export type NodeId = string;

export type Role = "follower" | "candidate" | "leader";

export interface LogEntry {
  term: number;
  index: number;
  command: unknown;
}

export interface RequestVote {
  type: "RequestVote";
  src: NodeId;
  dst: NodeId;
  term: number;
  candidateId: NodeId;
  lastLogIndex: number;
  lastLogTerm: number;
}

export interface RequestVoteReply {
  type: "RequestVoteReply";
  src: NodeId;
  dst: NodeId;
  term: number;
  voteGranted: boolean;
}

export interface AppendEntries {
  type: "AppendEntries";
  src: NodeId;
  dst: NodeId;
  term: number;
  leaderId: NodeId;
  prevLogIndex: number;
  prevLogTerm: number;
  entries: LogEntry[];
  leaderCommit: number;
}

export interface AppendEntriesReply {
  type: "AppendEntriesReply";
  src: NodeId;
  dst: NodeId;
  term: number;
  success: boolean;
  matchIndex: number;
  conflictTerm: number;
  conflictIndex: number;
}

export type Message =
  | RequestVote
  | RequestVoteReply
  | AppendEntries
  | AppendEntriesReply;

/** Narrowing helpers used by scenario assertions. */
export function isAppendEntries(m: Message): m is AppendEntries {
  return m.type === "AppendEntries";
}

export function isRequestVote(m: Message): m is RequestVote {
  return m.type === "RequestVote";
}
