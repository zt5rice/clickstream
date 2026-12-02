# ops_copilot

This package owns the typed contracts for the clickstream data and pipeline
operational plane.

**Current scope:** M6-01. It defines the asset registry, reciprocal lineage,
health snapshot shape, status semantics, and a standard-library validator. It
does not collect live telemetry yet.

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
