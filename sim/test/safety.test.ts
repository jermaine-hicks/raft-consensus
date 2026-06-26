import { describe, it, expect } from "vitest";
import { ScenarioBuilder } from "../src/driver.js";
import {
  checkElectionSafety,
  checkCommittedConsistency,
  checkLogMatching,
} from "../src/state.js";

/**
 * Cross-cutting safety invariants under partition heal + failover. These run a
 * sequence of partitions and submissions and then assert that the global Raft
 * safety properties hold over the exported state, regardless of the internal
 * timing.
 */
describe("safety invariants under churn (via Python core)", () => {
  it("survives a partition-heal cycle with all invariants intact", () => {
    const run = new ScenarioBuilder({ nodes: 5, seed: 30 })
      .tick(60)
      .submit("v1")
      .tick(40)
      // Split the cluster 3 / 2.
      .partition([
        ["n0", "n1", "n2"],
        ["n3", "n4"],
      ])
      .submit("v2")
      .tick(60)
      .heal()
      .tick(120)
      .submit("v3")
      .tick(80)
      .run();

    expect(checkElectionSafety(run.state)).toEqual([]);
    expect(checkCommittedConsistency(run.state)).toEqual([]);
    expect(checkLogMatching(run.state)).toEqual([]);
  });

  it("does not commit divergent entries across repeated leader churn", () => {
    const run = new ScenarioBuilder({ nodes: 5, seed: 42 })
      .tick(60)
      .submit("alpha")
      .tick(40)
      .isolate("n0")
      .tick(120)
      .heal()
      .tick(80)
      .submit("beta")
      .tick(80)
      .run();

    expect(checkCommittedConsistency(run.state)).toEqual([]);
    expect(checkLogMatching(run.state)).toEqual([]);
  });
});
