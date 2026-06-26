/**
 * Cluster simulator driver.
 *
 * The driver scripts Raft scenarios and runs them through the Python
 * consensus core via the `raft.scenario_runner` CLI, then exposes the
 * resulting cluster state for typed invariant assertions. This is the
 * interop seam: TypeScript builds the scenario, Python executes the
 * protocol, and the shared JSON schema carries the state back.
 */

import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { dirname, resolve } from "node:path";
import type {
  ClusterStateJson,
  ScenarioResult,
  ScenarioSpec,
  ScenarioStep,
  NodeStateJson,
} from "./state.js";

const __dirname = dirname(fileURLToPath(import.meta.url));
// sim/src -> repo root -> raft/python
const PYTHON_PKG_DIR = resolve(__dirname, "..", "..", "raft", "python");

export interface DriverOptions {
  pythonBin?: string;
}

/**
 * A fluent builder for scenarios. Methods accumulate steps; `run()` executes
 * the whole scenario in one Python invocation and returns the final state.
 */
export class ScenarioBuilder {
  private readonly spec: ScenarioSpec;
  private readonly options: DriverOptions;

  constructor(
    config: Omit<ScenarioSpec, "steps"> = {},
    options: DriverOptions = {},
  ) {
    this.spec = { steps: [], ...config };
    this.options = options;
  }

  private push(step: ScenarioStep): this {
    this.spec.steps.push(step);
    return this;
  }

  tick(ticks: number): this {
    return this.push({ action: "run", ticks });
  }

  submit(command: unknown): this {
    return this.push({ action: "submit", command });
  }

  submitTo(node: string, command: unknown): this {
    return this.push({ action: "submit_to", node, command });
  }

  isolate(node: string): this {
    return this.push({ action: "isolate", node });
  }

  partition(groups: string[][]): this {
    return this.push({ action: "partition", groups });
  }

  heal(): this {
    return this.push({ action: "heal" });
  }

  snapshot(): this {
    return this.push({ action: "snapshot" });
  }

  build(): ScenarioSpec {
    return this.spec;
  }

  run(): SimulationRun {
    const result = runScenario(this.spec, this.options);
    return new SimulationRun(result);
  }
}

/** Execute a scenario spec by shelling out to the Python scenario runner. */
export function runScenario(
  spec: ScenarioSpec,
  options: DriverOptions = {},
): ScenarioResult {
  const pythonBin = options.pythonBin ?? defaultPython();
  const proc = spawnSync(
    pythonBin,
    ["-m", "raft.scenario_runner"],
    {
      cwd: PYTHON_PKG_DIR,
      input: JSON.stringify(spec),
      encoding: "utf-8",
      maxBuffer: 64 * 1024 * 1024,
    },
  );
  if (proc.status !== 0) {
    throw new Error(
      `scenario_runner failed (exit ${proc.status}):\n${proc.stderr ?? ""}`,
    );
  }
  return JSON.parse(proc.stdout) as ScenarioResult;
}

function defaultPython(): string {
  // Prefer an explicit override, else the platform default.
  if (process.env.RAFT_PYTHON) return process.env.RAFT_PYTHON;
  return process.platform === "win32" ? "python" : "python3";
}

/** Wraps a scenario result with convenient typed accessors. */
export class SimulationRun {
  constructor(public readonly result: ScenarioResult) {}

  get state(): ClusterStateJson {
    return this.result.final;
  }

  get stepResults(): unknown[] {
    return this.result.results;
  }

  node(id: string): NodeStateJson {
    const n = this.state.nodes[id];
    if (!n) throw new Error(`no such node: ${id}`);
    return n;
  }

  nodes(): NodeStateJson[] {
    return Object.values(this.state.nodes);
  }

  leaders(): NodeStateJson[] {
    return this.nodes().filter((n) => n.role === "leader");
  }

  /** The single highest-term leader, or undefined if none/ambiguous. */
  leader(): NodeStateJson | undefined {
    const ls = this.leaders().sort(
      (a, b) => b.persistent.currentTerm - a.persistent.currentTerm,
    );
    if (ls.length === 0) return undefined;
    if (
      ls.length > 1 &&
      ls[0]!.persistent.currentTerm === ls[1]!.persistent.currentTerm
    ) {
      return undefined;
    }
    return ls[0];
  }
}
