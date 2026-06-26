"""Command-line scenario runner — the Python<->TypeScript interop boundary.

Reads a scenario spec as JSON on stdin (or from a file path argument), runs it
through the Raft core, and writes the resulting cluster state as JSON on
stdout. The TypeScript simulator drives scenarios by shelling out to:

    python -m raft.scenario_runner < scenario.json

The schema of both the input spec and the output state is the shared contract
documented in ``fixtures/SCHEMA.md``.
"""

from __future__ import annotations

import json
import sys

from .harness import run_scenario


def main(argv: list[str]) -> int:
    if len(argv) > 1:
        with open(argv[1], "r", encoding="utf-8") as fh:
            spec = json.load(fh)
    else:
        spec = json.load(sys.stdin)
    result = run_scenario(spec)
    json.dump(result, sys.stdout, indent=2, sort_keys=True)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main(sys.argv))
