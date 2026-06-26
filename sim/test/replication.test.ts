import { describe, it, expect } from "vitest";
import { ScenarioBuilder } from "../src/driver.js";
import {
  committedCommands,
  checkLogMatching,
  checkCommittedConsistency,
} from "../src/state.js";

describe("log replication (via Python core)", () => {
  it("replicates submitted commands to every node", () => {
    const run = new ScenarioBuilder({ nodes: 3, seed: 5 })
      .tick(40)
      .submit("set x=1")
      .submit("set y=2")
      .tick(60)
      .run();

    for (const node of run.nodes()) {
      const cmds = node.persistent.log.map((e) => e.command);
      expect(cmds).toContain("set x=1");
      expect(cmds).toContain("set y=2");
    }
  });

  it("keeps committed prefixes consistent across nodes", () => {
    const run = new ScenarioBuilder({ nodes: 5, seed: 8 })
      .tick(50)
      .submit("a")
      .submit("b")
      .submit("c")
      .tick(80)
      .run();

    const leader = run.leader();
    expect(leader).toBeDefined();
    const leaderCommitted = committedCommands(leader!);
    for (const node of run.nodes()) {
      const c = committedCommands(node);
      expect(leaderCommitted.slice(0, c.length)).toEqual(c);
    }
    expect(checkCommittedConsistency(run.state)).toEqual([]);
    expect(checkLogMatching(run.state)).toEqual([]);
  });

  it("lets an isolated follower catch up after the partition heals", () => {
    const warmup = new ScenarioBuilder({ nodes: 3, seed: 9 }).tick(40).run();
    const leader = warmup.leader();
    expect(leader).toBeDefined();
    const follower = warmup
      .nodes()
      .find((n) => n.role !== "leader")!;

    const run = new ScenarioBuilder({ nodes: 3, seed: 9 })
      .tick(40)
      .isolate(follower.id)
      .submit("c0")
      .submit("c1")
      .submit("c2")
      .tick(40)
      .heal()
      .tick(150)
      .run();

    const lead = run.leader()!;
    const caught = run.node(follower.id);
    expect(caught.persistent.log.length).toBe(lead.persistent.log.length);
    expect(checkLogMatching(run.state)).toEqual([]);
  });
});
