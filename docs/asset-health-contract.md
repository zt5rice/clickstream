# Asset health and lineage contract

Status: M6-01 contract, created 2026-12-01.

## Purpose

The normal monitoring view and the incident investigation layer must consume
the same asset model. This contract prevents two divergent truths: a dashboard
that says a table is healthy while an incident tool uses a different definition
of freshness or lineage.

## Asset model

The MVP registry covers ten assets:

1. producer
2. `clicks.raw`
3. `clicks.dlq`
4. Spark streaming job
5. `curated.page_views_1m`
6. `curated.campaign_stats_1m`
7. `olap.clicks`
8. `olap.page_views_1m`
9. dbt daily marts
10. API

Each asset records:

- type and layer;
- owner;
- upstream and downstream assets;
- at least one check;
- check kind, source, unit, threshold, severity, and description.

Lineage links must be reciprocal. The graph must be acyclic so correlation and
impact analysis cannot loop indefinitely.

## Health status semantics

- `HEALTHY`: the check ran and met its registered threshold.
- `DEGRADED`: the check ran and found a warning-level condition.
- `STALE`: expected data is older than the freshness contract.
- `FAILED`: a known check failure occurred.
- `UNKNOWN`: the check could not produce a trusted measurement.

`UNKNOWN` must never be rendered as green. A missing query result, timeout, or
collector failure must not be converted into a healthy state.

## Snapshot shape

A snapshot contains its registry version and one record per evaluated check:

```json
{
  "asset_id": "curated.page_views_1m",
  "check_id": "curated.page_views_1m.freshness",
  "kind": "freshness",
  "source": "postgres",
  "status": "UNKNOWN",
  "value": null,
  "threshold": {"operator": "lte", "value": 180},
  "unit": "seconds",
  "status_reason": "PostgreSQL query timed out.",
  "evidence_ref": "E2"
}
```

Every non-healthy record requires a status reason. `UNKNOWN` records require a
null value. Other statuses require a measured value. The threshold in the
snapshot must match the registered contract.

## Validation

```bash
make ops-copilot-validate
python -m ops_copilot \
  --registry ops_copilot/registry/asset_registry.json \
  --snapshot ops_copilot/examples/health_snapshot.example.json
```

The future collector may add assets, checks, or snapshots in follow-up tickets.
It should not redefine status semantics or lineage independently.

## Collector and baseline

`python -m ops_copilot.collect` produces a contract-valid JSON snapshot and a
Markdown asset-health matrix:

```bash
make ops-copilot-health
make ops-copilot-health OPS_COPILOT_MODE=live
```

The default `fixture` mode is deterministic and intended for tests/demos. The
`live` mode reads the local API, Prometheus, Kafka, PostgreSQL, ClickHouse,
Soda report, and dbt results. Unavailable or stale sources become `UNKNOWN`.

Runtime artifacts are written under `ops_copilot/data/`, which is ignored. Only
small static examples and schemas are committed.

The Prometheus alert set now uses `PipelineFreshnessStale` as the pipeline SLI.
The previous `KafkaConsumerLagHigh` rule was removed because Spark checkpoints
offsets through `assign()` and does not expose a broker consumer-group lag for
this pipeline.
