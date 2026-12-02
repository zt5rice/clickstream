"""Command-line validation for the clickstream operational contracts."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from ops_copilot.contracts import (
    DEFAULT_REGISTRY_PATH,
    ContractError,
    contract_summary,
    load_json,
    load_registry,
    validate_health_snapshot,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Validate clickstream operational contracts.")
    parser.add_argument(
        "--registry",
        type=Path,
        default=DEFAULT_REGISTRY_PATH,
        help="Asset registry JSON path.",
    )
    parser.add_argument(
        "--snapshot",
        type=Path,
        help="Optional health snapshot JSON path to validate against the registry.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        registry = load_registry(args.registry)
        result = {"ok": True, **contract_summary(registry)}
        if args.snapshot:
            snapshot = load_json(args.snapshot)
            validate_health_snapshot(snapshot, registry)
            result["snapshot_checks"] = len(snapshot["checks"])
    except (ContractError, OSError, json.JSONDecodeError) as exc:
        print(f"contract validation failed: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
