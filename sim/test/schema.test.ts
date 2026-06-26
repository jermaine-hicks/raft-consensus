import { describe, it, expect } from "vitest";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, resolve } from "node:path";
import { runScenario } from "../src/driver.js";
import type { ClusterStateJson } from "../src/state.js";
import { isAppendEntries, type Message } from "../src/messages.js";

const __dirname = dirname(fileURLToPath(import.meta.url));
const FIXTURES = resolve(__dirname, "..", "..", "fixtures");

/**
 * Interop schema tests: confirm the Python core emits exactly the JSON shape
 * the TypeScript types expect, and that committed fixtures stay in sync.
 */
describe("shared JSON schema interop", () => {
  it("exported cluster state matches the TS ClusterStateJson shape", () => {
    const { final } = runScenario({
      nodes: 3,
      seed: 5,
      steps: [{ action: "run", ticks: 40 }, { action: "submit", command: "k=v" }, { action: "run", ticks: 40 }],
    });
    const state: ClusterStateJson = final;
    expect(typeof state.tick).toBe("number");
    for (const node of Object.values(state.nodes)) {
      expect(["follower", "candidate", "leader"]).toContain(node.role);
      expect(typeof node.persistent.currentTerm).toBe("number");
      expect(Array.isArray(node.persistent.log)).toBe(true);
      expect(typeof node.volatile.commitIndex).toBe("number");
    }
  });

  it("the committed RPC fixture decodes under the typed schema", () => {
    const raw = readFileSync(resolve(FIXTURES, "rpc-samples.json"), "utf-8");
    const messages = JSON.parse(raw) as Message[];
    expect(messages.length).toBeGreaterThan(0);
    const appends = messages.filter(isAppendEntries);
    expect(appends.length).toBeGreaterThan(0);
    for (const m of messages) {
      expect(typeof m.term).toBe("number");
      expect(typeof m.src).toBe("string");
      expect(typeof m.dst).toBe("string");
    }
  });
});
