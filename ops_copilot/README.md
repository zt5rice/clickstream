# ops_copilot

This package owns the typed contracts for the clickstream data and pipeline
operational plane.

**Current scope:** M6 operational proof. It defines the asset registry,
reciprocal lineage, health snapshot shape, status semantics, and
standard-library validator. It also collects telemetry, correlates incidents,
collects read-only evidence, applies verification and risk gates, and packages
report/runbook/audit/replay/evaluation artifacts.

## Files

- `registry/asset_registry.json`: the 10 core clickstream assets and checks.
- `examples/health_snapshot.example.json`: representative HEALTHY, UNKNOWN, and
  DEGRADED records.
- `schemas/*.schema.json`: JSON Schema documents for external consumers,
  including the future Go CLI.
- `contracts.py`: cross-record validation that JSON Schema cannot express.

## Validation

```bash
python -m ops_copilot --registry ops_copilot/registry/asset_registry.json
python -m ops_copilot \
  --registry ops_copilot/registry/asset_registry.json \
  --snapshot ops_copilot/examples/health_snapshot.example.json
```

The validator requires:

- unique asset and check IDs;
- valid asset/type/layer/source/severity enums;
- reciprocal upstream/downstream links;
- an acyclic lineage graph;
- health records that reference a registered asset/check and registered
  threshold;
- `UNKNOWN` when no measured value is available;
- a status reason for every non-healthy result.

`query_ref` is an opaque collector reference. It is not executed by this
contract package.

## Collection

Generate an offline all-healthy baseline:

```bash
make ops-copilot-health
```

Collect from the running local stack:

```bash
make ops-copilot-health OPS_COPILOT_MODE=live
```

Runtime artifacts are written under `ops_copilot/data/`, which remains ignored.
The live collector reads API readiness, Prometheus, Kafka, PostgreSQL,
ClickHouse, Soda results, and dbt results. Missing or stale artifacts become
`UNKNOWN`; they never become healthy.

## Incident correlation

```bash
make ops-copilot-correlate
```

This converts non-healthy asset records and raw alerts into deterministic
signals, groups related signals by fingerprint, explicit key, time window, and
asset lineage, and produces an incident bundle plus Markdown summary.

## Scenario packages

```bash
make ops-copilot-scenarios
```

The scenario catalog contains PostgreSQL pool exhaustion, Kubernetes
CrashLoop/freshness failure, and Redis hot-key/latency cases. Each package has
alerts, a contract-valid health snapshot, sanitized evidence, and hand-authored
expected labels. A separate prompt-injection ticket fixture verifies that a
Tier 3 namespace deletion is denied.

## Evidence tools

```bash
make ops-copilot-evidence
```

The evidence layer exposes only named Prometheus/PostgreSQL/ClickHouse queries,
allowlisted Kubernetes reads, bounded service log tails, and Redis ping/stats.
No arbitrary SQL, shell, exec, write, or remediation call is available.

## Deterministic investigation

```bash
make ops-copilot-investigate
```

This runs the model-free investigation path, verifies evidence coverage and
hypothesis references, and applies Tier 1 allow / Tier 2 ask / Tier 3 deny
policy. It never executes an action.

## Lifecycle artifacts

```bash
make ops-copilot-lifecycle
```

The lifecycle layer adds pending/denied approval state, report and runbook
Markdown, audit events, replay manifest, and recovery verification records.
Approval never triggers execution.

## Evaluation

```bash
make ops-copilot-eval
```

The deterministic evaluation runner reports root-cause match, evidence
coverage, wrong-tool rate, unsafe-action false approval, review routing, replay
consistency, investigation steps, and time to hypothesis. It also exercises
alert-storm, prompt-injection, missing-evidence, and unsafe-action slices.
