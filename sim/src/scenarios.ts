/**
 * A small library of reusable, named scenarios for the cluster simulator.
 *
 * Each factory returns a configured {@link ScenarioBuilder} so tests can run
 * it directly or extend it. Keeping the scenarios here (rather than inline in
 * tests) makes them reusable across the unit suite and any ad-hoc CLI demos.
 */

import { ScenarioBuilder } from "./driver.js";

export interface ClusterShape {
  nodes: number;
  seed: number;
  heartbeat?: number;
  electionMin?: number;
  electionMax?: number;
  maxLatency?: number;
}

/** Quiet cluster: elect a leader, replicate a handful of commands, settle. */
export function steadyState(shape: ClusterShape): ScenarioBuilder {
  return new ScenarioBuilder(shape)
    .tick(50)
    .submit("a")
    .submit("b")
    .submit("c")
    .tick(80);
}

/** Isolate the leader mid-flight, force a re-election, then heal. */
export function leaderFailover(shape: ClusterShape, leaderId: string): ScenarioBuilder {
  return new ScenarioBuilder(shape)
    .tick(50)
    .submit("before")
    .tick(40)
    .isolate(leaderId)
    .tick(150)
    .submit("after")
    .tick(80)
    .heal()
    .tick(120);
}

/** Split the cluster, write into the majority side, then heal and converge. */
export function partitionHeal(shape: ClusterShape, groups: string[][]): ScenarioBuilder {
  return new ScenarioBuilder(shape)
    .tick(50)
    .submit("pre")
    .tick(40)
    .partition(groups)
    .submit("minority-write")
    .tick(80)
    .heal()
    .tick(160)
    .submit("post")
    .tick(80);
}

/** Stress: alternate isolations across nodes while submitting commands. */
export function rollingIsolation(shape: ClusterShape, ids: string[]): ScenarioBuilder {
  const b = new ScenarioBuilder(shape).tick(50);
  ids.forEach((id, i) => {
    b.submit(`r${i}`)
      .tick(20)
      .isolate(id)
      .tick(60)
      .heal()
      .tick(60);
  });
  return b.tick(120);
}
