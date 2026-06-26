/**
 * Typed views over the JSON cluster state exported by the Python core, plus
 * invariant checks the simulator asserts after each scenario.
 *
 * The shapes here match `RaftNode.to_json()` / `Network.to_json()` in the
 * Python package. Keeping them in one place means a schema drift surfaces as a
 * TypeScript error in exactly one file.
 */

import type { LogEntry, NodeId, Role } from "./messages.js";

export interface PersistentStateJson {
  currentTerm: number;
  votedFor: NodeId | null;
  log: LogEntry[];
}

export interface VolatileStateJson {
  commitIndex: number;
  lastApplied: number;
  nextIndex: Record<NodeId, number>;
  matchIndex: Record<NodeId, number>;
}

export interface NodeStateJson {
  id: NodeId;
  role: Role;
  leaderId: NodeId | null;
  persistent: PersistentStateJson;
  volatile: VolatileStateJson;
  electionTimeout: number;
  electionElapsed: number;
}

export interface ClusterStateJson {
  tick: number;
  nodes: Record<NodeId, NodeStateJson>;
}

/** A scenario step, mirrored from the Python `apply_step` dispatcher. */
export type ScenarioStep =
  | { action: "run"; ticks: number }
  | { action: "submit"; command: unknown }
  | { action: "submit_to"; node: NodeId; command: unknown }
  | { action: "isolate"; node: NodeId }
  | { action: "partition"; groups: NodeId[][] }
  | { action: "heal" }
  | { action: "snapshot" };

export interface ScenarioSpec {
  nodes?: number;
  seed?: number;
  electionMin?: number;
  electionMax?: number;
  heartbeat?: number;
  minLatency?: number;
  maxLatency?: number;
  steps: ScenarioStep[];
}

export interface ScenarioResult {
  final: ClusterStateJson;
  results: unknown[];
}

/** Return the committed command prefix of a node, in log order. */
export function committedCommands(node: NodeStateJson): unknown[] {
  const out: unknown[] = [];
  const log = node.persistent.log;
  // log is 1-based via index field; commitIndex counts real entries.
  for (const entry of log) {
    if (entry.index <= node.volatile.commitIndex) {
      out.push(entry.command);
    }
  }
  return out;
}

export function leadersOf(state: ClusterStateJson): NodeStateJson[] {
  return Object.values(state.nodes).filter((n) => n.role === "leader");
}

/**
 * Election Safety: at most one leader may exist per term. Returns a list of
 * human-readable violations (empty when the invariant holds).
 */
export function checkElectionSafety(state: ClusterStateJson): string[] {
  const byTerm = new Map<number, NodeId[]>();
  for (const node of leadersOf(state)) {
    const term = node.persistent.currentTerm;
    const ids = byTerm.get(term) ?? [];
    ids.push(node.id);
    byTerm.set(term, ids);
  }
  const violations: string[] = [];
  for (const [term, ids] of byTerm) {
    if (ids.length > 1) {
      violations.push(`term ${term} has multiple leaders: ${ids.join(", ")}`);
    }
  }
  return violations;
}

/**
 * State Machine Safety (the important one): no two nodes may have *different*
 * commands committed at the same log index. This is the invariant the hidden
 * bug ultimately threatens.
 */
export function checkCommittedConsistency(state: ClusterStateJson): string[] {
  const committedAtIndex = new Map<number, { command: unknown; by: NodeId }>();
  const violations: string[] = [];
  for (const node of Object.values(state.nodes)) {
    for (const entry of node.persistent.log) {
      if (entry.index > node.volatile.commitIndex) continue;
      const seen = committedAtIndex.get(entry.index);
      if (seen === undefined) {
        committedAtIndex.set(entry.index, { command: entry.command, by: node.id });
      } else if (JSON.stringify(seen.command) !== JSON.stringify(entry.command)) {
        violations.push(
          `index ${entry.index}: ${seen.by} committed ${JSON.stringify(
            seen.command,
          )} but ${node.id} committed ${JSON.stringify(entry.command)}`,
        );
      }
    }
  }
  return violations;
}

/**
 * Log Matching: if two logs contain an entry with the same index and term,
 * the logs are identical in all entries up through that index.
 */
export function checkLogMatching(state: ClusterStateJson): string[] {
  const nodes = Object.values(state.nodes);
  const violations: string[] = [];
  for (let a = 0; a < nodes.length; a++) {
    for (let b = a + 1; b < nodes.length; b++) {
      const na = nodes[a]!;
      const nb = nodes[b]!;
      const byIndexA = new Map(na.persistent.log.map((e) => [e.index, e]));
      for (const eb of nb.persistent.log) {
        const ea = byIndexA.get(eb.index);
        if (ea && ea.term === eb.term) {
          // Same index+term must imply same command.
          if (JSON.stringify(ea.command) !== JSON.stringify(eb.command)) {
            violations.push(
              `index ${eb.index} term ${eb.term}: ${na.id} and ${nb.id} disagree on command`,
            );
          }
        }
      }
    }
  }
  return violations;
}
