# Read-only evidence tools

Status: M6-05, created 2026-12-02.

## Contract

Evidence collection is limited to named queries and bounded read operations:

- `query_prometheus` with an allowlisted `query_id`;
- `query_postgres` with an allowlisted `query_id`;
- `query_clickhouse` with an allowlisted `query_id`;
- `get_k8s_state` with an allowlisted resource kind/name;
- `get_recent_logs` with an allowlisted service and bounded tail;
- `get_redis_health` with `ping` or `stats`.

There is no raw SQL, arbitrary shell, write operation, exec endpoint, or
remediation action in this layer. A missing source becomes an evidence gap
record, not an exception that hides the failure.

## Evidence records

Each record contains:

- stable `evidence_ref`;
- status (`available` or `gap`);
- tool and sanitized input;
- source;
- observation time;
- value and unit;
- short summary;
- sanitization marker.

Records are stored in a per-incident JSON bundle under ignored
`ops_copilot/data/evidence/`.

## Scenario fixtures

```bash
make ops-copilot-evidence
```

This imports the three sanitized scenario evidence bundles into the evidence
store format so the verifier and report layers can consume stable evidence
references.
