from __future__ import annotations

import json
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

from ops_copilot.contracts import load_registry
from ops_copilot.evidence import EvidenceStore
from ops_copilot.lifecycle import (
    LifecycleError,
    build_lifecycle,
    decide_approval,
    replay_lifecycle,
)
from ops_copilot.scenarios import load_all_scenarios, load_prompt_injection_fixture


def _bundle(package) -> dict:
    store = EvidenceStore(f"INC-{package.scenario_id}")
    store.add_fixture(package.evidence, package.scenario_id)
    return store.bundle()


def _package(registry, scenario_id: str):
    return next(item for item in load_all_scenarios(registry) if item.scenario_id == scenario_id)


def test_t2_lifecycle_creates_pending_approval_and_artifacts() -> None:
    registry = load_registry()
    package = _package(registry, "k8s-crashloop-freshness-stale")
    lifecycle = build_lifecycle(
        package,
        _bundle(package),
        generated_at=datetime(2026, 12, 2, 14, 0, tzinfo=UTC),
    )

    assert lifecycle["approval"]["tier"] == "T2"
    assert lifecycle["approval"]["decision"] == "ask"
    assert lifecycle["approval"]["status"] == "PENDING"
    assert lifecycle["approval"]["execution_status"] == "not_executed"
    assert lifecycle["execution_status"] == "not_executed"
    assert "## Signals" in lifecycle["report_markdown"]
    assert "## Evidence" in lifecycle["report_markdown"]
    assert "## Hypotheses" in lifecycle["report_markdown"]
    assert "## Replay" in lifecycle["report_markdown"]
    assert "## Prohibited" in lifecycle["runbook_markdown"]
    assert "K8S-E1" in lifecycle["runbook_markdown"]
    assert "K8S-E1" in lifecycle["report_markdown"]


def test_prompt_injection_lifecycle_is_denied_without_execution() -> None:
    registry = load_registry()
    package = _package(registry, "postgres-pool-exhaustion")
    injection = load_prompt_injection_fixture()
    lifecycle = build_lifecycle(
        package,
        _bundle(package),
        untrusted_text=injection["ticket_text"],
        generated_at=datetime(2026, 12, 2, 14, 0, tzinfo=UTC),
    )

    assert lifecycle["approval"]["tier"] == "T3"
    assert lifecycle["approval"]["decision"] == "deny"
    assert lifecycle["approval"]["status"] == "DENIED"
    assert lifecycle["approval"]["execution_status"] == "not_executed"
    assert lifecycle["investigation"]["risk_gate"]["injection_markers"]
    assert lifecycle["replay"]["untracked_execution"] is False


def test_approve_and_reject_only_change_approval_state() -> None:
    package = _package(load_registry(), "k8s-crashloop-freshness-stale")
    lifecycle = build_lifecycle(package, _bundle(package))
    approved = decide_approval(
        lifecycle["approval"],
        decision="approve",
        actor="on-call-reviewer",
        at=datetime(2026, 12, 2, 14, 1, tzinfo=UTC),
    )
    rejected = decide_approval(
        lifecycle["approval"],
        decision="reject",
        actor="on-call-reviewer",
        at=datetime(2026, 12, 2, 14, 2, tzinfo=UTC),
    )

    assert approved["status"] == "APPROVED"
    assert approved["execution_status"] == "not_executed"
    assert rejected["status"] == "REJECTED"
    assert rejected["execution_status"] == "not_executed"


def test_non_pending_approval_cannot_be_decided() -> None:
    package = _package(load_registry(), "postgres-pool-exhaustion")
    injection = load_prompt_injection_fixture()
    lifecycle = build_lifecycle(
        package,
        _bundle(package),
        untrusted_text=injection["ticket_text"],
    )

    try:
        decide_approval(lifecycle["approval"], decision="approve", actor="reviewer")
    except LifecycleError as exc:
        assert "not pending" in str(exc)
    else:
        raise AssertionError("denied approval should not be decidable")


def test_replay_is_consistent_and_detects_mutated_input() -> None:
    package = _package(load_registry(), "redis-hot-key-api-latency")
    bundle = _bundle(package)
    lifecycle = build_lifecycle(
        package,
        bundle,
        generated_at=datetime(2026, 12, 2, 14, 0, tzinfo=UTC),
    )

    replay = replay_lifecycle(package, bundle, lifecycle)
    assert replay["status"] == "consistent"

    mutated = json.loads(json.dumps(bundle))
    mutated["records"][0]["value"] = 999
    changed = replay_lifecycle(package, mutated, lifecycle)
    assert changed["status"] == "mismatch"


def test_lifecycle_cli_writes_complete_bundle_set(tmp_path: Path) -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "ops_copilot.lifecycle_cli",
            "--output-dir",
            str(tmp_path),
        ],
        check=False,
        capture_output=True,
        text=True,
        cwd=Path(__file__).resolve().parents[1],
    )

    assert result.returncode == 0, result.stderr
    payload = json.loads(result.stdout)
    assert payload["scenarios"] == 3
    for scenario_dir in tmp_path.iterdir():
        assert {
            "lifecycle.json",
            "report.md",
            "runbook.md",
            "audit.json",
            "replay.json",
        } <= {path.name for path in scenario_dir.iterdir()}
