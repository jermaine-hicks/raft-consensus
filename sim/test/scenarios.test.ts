import { describe, it, expect } from "vitest";
import {
  steadyState,
  leaderFailover,
  partitionHeal,
  rollingIsolation,
} from "../src/scenarios.js";
import {
  checkElectionSafety,
  checkCommittedConsistency,
  checkLogMatching,
  committedCommands,
  type ClusterStateJson,
} from "../src/state.js";
import type { SimulationRun } from "../src/driver.js";

function expectAllInvariants(run: SimulationRun) {
  const state: ClusterStateJson = run.state;
  expect(checkElectionSafety(state)).toEqual([]);
  expect(checkCommittedConsistency(state)).toEqual([]);
  expect(checkLogMatching(state)).toEqual([]);
}

describe("named scenario library", () => {
  it("steady state commits all submitted commands in order", () => {
    const run = steadyState({ nodes: 3, seed: 5, heartbeat: 3 }).run();
    const leader = run.leader();
    expect(leader).toBeDefined();
    const committed = committedCommands(leader!);
    expect(committed).toEqual(["a", "b", "c"]);
    expectAllInvariants(run);
  });

  it("survives leader failover with safety intact", () => {
    const warm = steadyState({ nodes: 5, seed: 11 }).run();
    const leaderId = warm.leader()!.id;
    const run = leaderFailover({ nodes: 5, seed: 11 }, leaderId).run();
    expect(run.leader()).toBeDefined();
    expectAllInvariants(run);
  });

  it("partition + heal does not commit divergent entries", () => {
    const run = partitionHeal({ nodes: 5, seed: 30 }, [
      ["n0", "n1", "n2"],
      ["n3", "n4"],
    ]).run();
    expectAllInvariants(run);
  });

  it("rolling isolation across all nodes preserves invariants", () => {
    const ids = ["n0", "n1", "n2", "n3", "n4"];
    const run = rollingIsolation({ nodes: 5, seed: 77 }, ids).run();
    expectAllInvariants(run);
  });

  it.each([1, 2, 3, 4, 5, 6])(
    "steady state holds invariants across seed %i",
    (seed) => {
      const run = steadyState({ nodes: 3, seed }).run();
      expectAllInvariants(run);
    },
  );
});
