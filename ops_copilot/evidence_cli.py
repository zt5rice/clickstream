"""CLI for importing scenario evidence or exercising one read-only tool call."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from ops_copilot.contracts import load_json, load_registry
from ops_copilot.evidence import EvidenceExecutor, EvidenceStore, import_fixture_evidence
from ops_copilot.scenarios import load_all_scenarios


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Manage read-only incident evidence.")
    subparsers = parser.add_subparsers(dest="command", required=True)
    fixture = subparsers.add_parser("import-fixtures", help="Import static scenario evidence.")
    fixture.add_argument("--output-dir", type=Path, default=Path("ops_copilot/data/evidence"))
    tool = subparsers.add_parser("run-tool", help="Execute one allowlisted read-only tool call.")
    tool.add_argument("--incident-id", required=True)
    tool.add_argument("--call", type=Path, required=True)
    tool.add_argument("--output", type=Path, default=Path("ops_copilot/data/evidence/latest.json"))
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "import-fixtures":
        packages = load_all_scenarios(load_registry())
        results = []
        for package in packages:
            output = args.output_dir / f"{package.scenario_id}.json"
            bundle = import_fixture_evidence(
                package.scenario_id,
                package.evidence,
                output,
            )
            results.append(bundle["summary"])
        print(json.dumps({"scenarios": len(results), "summaries": results}, indent=2))
        return 0

    store = EvidenceStore(args.incident_id, args.output)
    call = load_json(args.call)
    record = store.record_tool_call(call, EvidenceExecutor())
    store.write()
    print(json.dumps(record, indent=2, sort_keys=True))
    return 0 if record["status"] == "available" else 1


if __name__ == "__main__":
    raise SystemExit(main())
