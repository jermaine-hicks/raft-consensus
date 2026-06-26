import { describe, it, expect } from "vitest";
import { ScenarioBuilder } from "../src/driver.js";
import { checkElectionSafety } from "../src/state.js";

describe("leader election (via Python core)", () => {
  it("elects a single stable leader in a quiet 3-node cluster", () => {
    const run = new ScenarioBuilder({ nodes: 3, seed: 2 })
      .tick(60)
      .run();
    const leader = run.leader();
    expect(leader).toBeDefined();
    expect(run.leaders().length).toBe(1);
  });

  it("never has two leaders in the same term", () => {
    const run = new ScenarioBuilder({ nodes: 5, seed: 14 })
      .tick(200)
      .run();
    expect(checkElectionSafety(run.state)).toEqual([]);
  });

  it("re-elects from the majority partition after leader isolation", () => {
    const first = new ScenarioBuilder({ nodes: 5, seed: 11 }).tick(80).run();
    const oldLeader = first.leader();
    expect(oldLeader).toBeDefined();

    const run = new ScenarioBuilder({ nodes: 5, seed: 11 })
      .tick(80)
      .isolate(oldLeader!.id)
      .tick(300)
      .run();

    const leader = run.leader();
    expect(leader).toBeDefined();
    expect(leader!.id).not.toBe(oldLeader!.id);
    expect(checkElectionSafety(run.state)).toEqual([]);
  });
});
