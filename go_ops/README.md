# go_ops — clickstream control-plane CLI

Read-only CLI for the clickstream FastAPI (P2-06, ZHA-145). Pure Go standard
library, no third-party dependencies; script-friendly exit codes.

```bash
make go-ops-test    # run Go unit tests in golang:1.24.3-alpine
make go-ops-build   # build ./go_ops/bin/go_ops (Linux binary)
```

Commands (against the running local API):

```bash
go_ops health    --base-url http://localhost:8000   # ready check
go_ops topics    --base-url http://localhost:8000   # Kafka topics + partitions
go_ops freshness --base-url http://localhost:8000   # latest curated window + stale seconds
go_ops status    --base-url http://localhost:8000   # all of the above
```

Incident and asset views (read-only local artifacts):

```bash
go_ops incident inspect <incident-id|lifecycle.json> --format text
go_ops asset-health --snapshot ops_copilot/data/health-snapshot.json --format text
go_ops asset-health --snapshot ops_copilot/data/health-snapshot.json --format json
```

`incident inspect` returns exit code 1 when the verifier is not `PASS` or the
approval is denied. `asset-health` returns exit code 1 unless all assets are
healthy. Neither command executes remediation or arbitrary shell commands.

Concurrent read-only preflight:

```bash
make go-ops-probe
go_ops probe --format json
```

The probe checks API readiness, Prometheus health, Alertmanager health, and
kafka-exporter metrics concurrently. Each request has an independent timeout;
one failed probe does not block the others.

Exit code is `1` when the API is unhealthy, unreachable, or the pipeline is
stale beyond 180 seconds.
