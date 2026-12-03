# clickstream — Real-Time Clickstream Streaming Pipeline

> **Personal / portfolio project** — built from scratch for learning and job
> applications. Not affiliated with any employer; all data is synthetic and all
> metrics come from our own local/demo runs.

A resume-building project: **Kafka + Spark/Flink + EKS** real-time clickstream pipeline.

The current operational proof is **M6 — Data & Pipeline Reliability Control
Plane**: unified asset health plus a controlled incident investigation layer.

- **Design doc:** [DESIGN.md](DESIGN.md) — architecture, tech-stack coverage matrix, milestones, deployment paths.
- **Stack:** Python, Java/Scala (optional), Apache Kafka, Spark Structured Streaming, optional Flink, PostgreSQL,
  FastAPI (REST/JSON, optional gRPC/WebSockets), Docker, kind, AWS EKS (Terraform), Prometheus/Grafana, GitHub Actions, pytest.

## Architecture

```mermaid
flowchart TB
    P["producer/ — click simulator (~100 ev/s)"]
    K["Kafka (KRaft) — clicks.raw"]
    DLQ["clicks.dlq"]
    SP["Spark Structured Streaming — parse + 1-min windows"]
    PG[("PostgreSQL — curated")]
    CH[("ClickHouse — OLAP")]
    API["FastAPI — read-only"]
    REDIS[("Redis — cache + rate limit")]
    AIR["Airflow — freshness check + daily rollup"]
    DBT["dbt — models/tests"]
    Q["Soda + native CH checks"]
    GO["go_ops CLI"]
    AI["ai_assistant"]
    GRA["Grafana / Prometheus"]

    P -->|JSON events| K
    K --> SP
    SP -->|valid events| PG
    SP -->|raw + windows| CH
    SP -->|parse failures| DLQ
    PG --> API
    CH --> API
    API --> REDIS
    API --> GRA
    AIR -->|schedules/validates| PG
    DBT -->|transform layer| PG
    Q --> PG
    Q --> CH
    GO --> API
    AI --> API

    subgraph DEPLOY["Deployment"]
      direction LR
      COMPOSE["Docker Compose (local)"]
      KIND["kind + Helm"]
      EKS["Terraform EKS (SPOT, teardown after demo)"]
    end
    DEPLOY -. runs the core stack .-> API
```

See [docs/design-decisions.md](docs/design-decisions.md) for the key choices and
trade-offs behind this architecture.

## Quick Start (local)

```bash
make up      # docker compose up -d (Kafka, Spark, Postgres, Prometheus, Grafana, API)
make test    # run unit + integration tests
make down    # teardown
```

## M6 — Data & Pipeline Reliability Control Plane

This is one project with two modes:

- **Normal mode:** a unified health matrix for 10 core pipeline, table, and
  service assets.
- **Incident mode:** correlated signals, read-only evidence, evidence-backed
  hypotheses, deterministic verification, risk gating, approval, report,
  runbook, audit, replay, and evaluation.

```mermaid
flowchart LR
    A["Pipeline / table / service assets"] --> B["Health snapshots"]
    B --> C["Asset health matrix"]
    B --> D["Signal normalizer"]
    D --> E["Incident correlation"]
    E --> F["Read-only evidence tools"]
    F --> G["Verifier + evidence gaps"]
    G --> H["Tier 1 allow / Tier 2 ask / Tier 3 deny"]
    H --> I["Human approval"]
    I --> J["Report + runbook + audit + replay"]
    J --> K["3-case evaluation + failure slices"]
```

```bash
make ops-copilot-health        # normal health matrix
make ops-copilot-correlate     # alerts -> incidents
make ops-copilot-evidence      # sanitized evidence bundles
make ops-copilot-investigate   # hypotheses + verifier + risk gate
make ops-copilot-lifecycle     # approval/report/runbook/audit/replay
make ops-copilot-eval          # 3 cases + failure slices
```

The 5-minute walkthrough is in [docs/incident-demo.md](docs/incident-demo.md).
All incident data is synthetic or sanitized local fixture data. No remediation
is executed.

## Measured metrics (by phase)

Measured on a local run (macOS + colima/Docker, `make up`, steady mode, ~53 min);
see [docs/demo-checklist.md](docs/demo-checklist.md) for step-by-step reproduction
and [PLAN.md](PLAN.md) §9 for methodology.

### Phase 1 — local pipeline (2026-09-01)

| Metric | Value |
|---|---|
| Producer throughput (steady) | ~100.0 events/s, 0 failed |
| Events produced (run) | ~319k in ~53 min |
| End-to-end freshness | 0 s (latest 1-min window is the current minute) |
| DLQ depth | 0 |
| API p50/p95 — `/api/v1/summary` | 25.6 / 32.9 ms (client) · 21 / 46 ms (Prometheus) |
| API p50/p95 — `/api/v1/events/recent` | 46.9 / 73.1 ms (client) · 42 / 90 ms (Prometheus) |
| API p50/p95 — `/api/v1/top/pages` | 10.4 / 14.6 ms (client) · 8.5 / 22 ms (Prometheus) |
| Curated storage after ~53 min | Postgres `page_views_1m` 22,754 rows · ClickHouse `olap.clicks` 319,759 events |

Measured 2026-09-02 06:54 UTC (= 2026-09-01 23:54 PDT).

### Phase 2 — engineering verification (2026-09-04)

| Check | Result |
|---|---|
| dbt models / tests | 4 models built · 15/15 data tests pass |
| Data quality (Soda + native ClickHouse) | 11/11 checks pass |
| Delta Lake (local) | 60 events → 60 rows · MERGE run twice, idempotent |
| Python test suite | 111 passed · ruff clean (pyspark skipped in venv) |

### Phase 3 — kind / Helm / EKS (2026-09-06/07)

| Check | Result |
|---|---|
| kind + Helm | all core pods Ready; API `/ready` all-true |
| Real EKS run (us-west-2, SPOT `t3.medium` ×1) | 55 resources; all pods Ready; `/ready` all-true; destroyed same session |
| EKS cost | < $2 for ~30–40 min (incl. NAT/EIP/node/EBS) |

### Phase 4 — reliability (2026-09-07/08)

| Check | Result |
|---|---|
| k6 load test (20 VUs) | 3,227 requests ≈ 46 req/s · p95 180.6 ms · 0% errors |
| Chaos MTTR (kind) | API pod 21s · Kafka pod 33s |
| SLO snapshot | availability 100% · p95 180.6 ms · DLQ 0 (short-run) |

All numbers come from our own demo runs; see `docs/m4-results.md` and
`docs/eks-run-2026-09-07.md` for detail and honest caveats.

## Next Steps

Phases 1–5 and the M6 operational proof are complete (local pipeline →
data-engineering add-ons → kind/Helm/GHCR/Terraform/EKS →
SLO/runbooks/load-test/chaos → portfolio packaging → data reliability and
controlled incident operations). Optional/deferred items and the next roadmap live in
[PLAN.md](PLAN.md).

## Phase add-ons index

- **Phase 1 — core pipeline** (producer, Kafka, Spark, PG/CH, API, monitoring):
  live demo in [docs/demo-checklist.md](docs/demo-checklist.md).
- **Phase 2 — data engineering**: Airflow, dbt, Delta, Soda/quality, Redis,
  go_ops, Ansible, ai_assistant (sections below).
- **Phase 3 — deployment**: kind, Helm + cert-manager, GHCR CI, Terraform EKS,
  teardown — plus the real-run notes in
  [docs/eks-run-2026-09-07.md](docs/eks-run-2026-09-07.md).
- **Phase 4 — reliability**: SLO/error budget, runbooks/PIR, load testing,
  chaos drills — results in [docs/m4-results.md](docs/m4-results.md).
- **M6 — operational proof**: asset health, alert correlation, read-only
  evidence, verifier/risk gate, lifecycle/replay, and evaluation —
  see [docs/incident-demo.md](docs/incident-demo.md).
- **Design decisions & trade-offs**:
  [docs/design-decisions.md](docs/design-decisions.md).

## Live demo

See [docs/demo-checklist.md](docs/demo-checklist.md) for a step-by-step checklist
(URLs, health checks, PromQL queries, Grafana panels) to run a live demo of the
local stack.

For the normal-monitoring + incident narrative, see
[docs/incident-demo.md](docs/incident-demo.md).

## Phase 4 add-ons — SLO/SLI + error budget (P4-01)

SLI definitions (availability / p95 / freshness / DLQ) with PromQL, demo SLO
targets and an error-budget + burn-rate policy are documented in
[docs/slo-sli-error-budget.md](docs/slo-sli-error-budget.md).

## Phase 4 add-ons — runbooks + PIR (P4-02)

Runbooks for the main alerts (API unhealthy, freshness stale, DLQ non-empty,
Kafka down, EKS cost guard) plus a blameless Post-Incident Review template —
see [docs/runbooks.md](docs/runbooks.md) and
[docs/pir-template.md](docs/pir-template.md).

## Phase 4 add-ons — load testing (P4-03)

k6 read-API load test (`make load-test`, pinned `grafana/k6`) plus capacity
notes — see [docs/load-testing-capacity.md](docs/load-testing-capacity.md).

## Phase 4 add-ons — chaos drills (P4-04)

Kind-based failure drills (delete API deployment / Kafka pod) that measure
self-healing MTTR — see [docs/chaos-drills.md](docs/chaos-drills.md).

## Phase 2 add-ons — Airflow (P2-01)

Batch orchestration with Apache Airflow (`LocalExecutor`, pinned image + DAGs in
`etl/dags/`). Requires the Postgres service (the metadata DB is `airflow` on the
same Postgres container).

```bash
docker compose up -d airflow-db-init airflow-init airflow-scheduler airflow-webserver
open http://localhost:8082   # Airflow UI (admin / admin)
```

DAGs:

- `clickstream_freshness_check` — every 15 min; fails the run when the latest
  curated 1-minute window is older than `FRESHNESS_MAX_STALE_SECONDS` (default
  180s), i.e. an alert when the pipeline falls behind.
- `clickstream_daily_rollup` — daily, idempotent rollup of `page_views_1m` into
  `curated.daily_summary` (`ON CONFLICT` upsert).

## Phase 2 add-ons — dbt (P2-02)

dbt models + tests on the curated Postgres schema (project in `dbt/`). Requires
the Postgres service; the host port is **5433** so a local Postgres on 5432 does
not clash with the Docker one.

```bash
make dbt-run    # build staging views + daily marts
make dbt-test   # run 15 data tests (not_null / accepted_values / uniqueness)
```

Layers:

- `staging` — thin views over the `curated` source tables
  (`page_views_1m`, `campaign_stats_1m`).
- `marts` — daily rollups `daily_page_summary` (exact views, no double-counted
  approx users) and `daily_campaign_summary`.

Connection comes from `dbt/profiles.yml` and can be overridden with
`DBT_HOST` / `DBT_PORT` env vars.

## Phase 2 add-ons — Delta Lake (P2-03)

Local lakehouse demo with **Delta Lake** (no cloud account): reads a
deterministic sample fixture, writes it to a Delta table, and upserts a daily
summary with Delta `MERGE` (run twice to prove idempotency).

```bash
make delta-demo
```

See [docs/lakehouse-delta.md](docs/lakehouse-delta.md) for the Delta vs Iceberg
decision and merge semantics.

## Phase 2 add-ons — data quality (P2-04)

Soda Core checks on the curated Postgres schema plus native ClickHouse checks;
results are merged into JSON + HTML reports.

```bash
make quality-run
open quality/target/quality-report.html
```

See [docs/data-quality-soda.md](docs/data-quality-soda.md) for details.

## Phase 2 add-ons — Redis cache + rate limiting (P2-05)

- **Cache**: hot read endpoints (`/api/v1/summary`, `/api/v1/top/*`) are cached
  in Redis for `CACHE_TTL_SECONDS` (default 10s).
- **Rate limit**: read endpoints are limited per client IP to
  `RATE_LIMIT_MAX_REQUESTS` per `RATE_LIMIT_WINDOW_SECONDS` (default 60/60s);
  breaches return `429` with a `Retry-After` header.
- Redis is optional at runtime: if it is unreachable the cache degrades to a
  no-op and the limiter fails open, so the read-only API keeps working.

## Phase 2 add-ons — go_ops CLI (P2-06)

Read-only Go control-plane CLI for the API (`health`, `topics`, `freshness`,
`status`), plus M6 `incident inspect`, `asset-health`, and concurrent `probe`
commands. It is pure Go standard library, built/tested in a pinned `golang`
Docker image.

```bash
make go-ops-test    # unit tests in golang:1.24.3-alpine
make go-ops-build   # build go_ops/bin/go_ops
make go-ops-probe   # concurrent read-only preflight
```

The language split is deliberate: Python owns data-quality checks, controlled
agent orchestration, and evaluation; Go owns small, stateless, read-only
operational tools. This is not a production Go service claim.

See [go_ops/README.md](go_ops/README.md) for usage.

## Phase 2 add-ons — Ansible (P2-07)

Provisioning playbooks in `ansible/`: a runnable local-demo playbook (checks
Docker/colima and ensures local services are up) plus a reference playbook for
preparing a Linux EKS bastion.

```bash
make ansible-check     # local playbook, --check mode
make ansible-provision # ensure local services are running
```

See [ansible/README.md](ansible/README.md).

## Phase 2 add-ons — ai_assistant (P2-08)

FastAPI assistant that explains alerts, generates **read-only** SQL against an
allowlisted table set, and runs z-score anomaly detection on Prometheus
metrics. Default LLM provider is **mock** (no API key, public-repo safe); an
OpenAI-compatible provider can be enabled via env vars.

```bash
make ai-assistant-up
curl -s http://localhost:8090/health
```

See [docs/ai-assistant.md](docs/ai-assistant.md) and
[ai_assistant/README.md](ai_assistant/README.md).

## Phase 3 add-ons — kind (P3-01)

Local Kubernetes deployment of the core subset (PostgreSQL, ClickHouse, Redis,
Kafka KRaft, API) plus a Spark verification Job. Manifests live in `k8s/`
(kustomize).

```bash
make kind-up          # create the kind cluster (control-plane + worker)
make kind-load        # load locally-built api/spark images into kind
make kind-apply       # apply the clickstream manifests (namespace + core services)
make kind-topics      # create clicks.raw / clicks.dlq (kafka-init Job)
make kind-spark-check # run the Spark (Delta) verification Job
make kind-down        # delete the cluster
```

Verified on 2026-09-06: all core pods `Running/Ready`, API `/ready` returns
postgres/clickhouse/kafka all `true`, and the Spark Job completes with an
idempotent Delta write (60 events). Notes and fixes that came out of the kind
bring-up are documented in `docs/kind-bring-up.md`.

## Phase 3 add-ons — Helm + cert-manager (P3-03)

The same core subset is packaged as a values-driven Helm chart at
`k8s/helm/clickstream` (PostgreSQL, ClickHouse, Redis, Kafka KRaft, API,
`kafka-init` Job, optional self-signed ClusterIssuer).

```bash
make helm-lint                 # helm lint
make helm-install-cert-manager # install cert-manager v1.16.3
make helm-up                   # helm upgrade --install into namespace clickstream
kubectl -n clickstream get pods
```

Verified on 2026-09-06 on kind: release `deployed`, all core pods
`Running/Ready`, `kafka-init` Job `Completed` (topics auto-created), API
`/ready` = all checks `true`, and ClusterIssuer `clickstream-selfsigned`
`Ready=True`.

## Phase 3 add-ons — CI/CD: GHCR images (P3-04)

`.github/workflows/build-images.yml` builds and pushes producer/api/spark/etl/
ai-assistant images to **GHCR** on `main` (tagged `sha-<commit>` + `latest`),
ignores doc-only changes, and cancels superseded runs. The optional EKS deploy
step exists but is disabled (`if: false`) until Phase 3 EKS is ready.

```bash
# Manual trigger from the GitHub UI: Actions → "Build & push images (GHCR)"
# Required when enabling the deploy step:
#   secrets: AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
#   vars:    AWS_REGION / EKS_CLUSTER_NAME
```

See [docs/ghcr-ci.md](docs/ghcr-ci.md).

## Phase 3 add-ons — Terraform EKS (P3-02)

`terraform/` defines the EKS platform: VPC (2 AZs + NAT) and EKS cluster with a
managed node group (`t3.medium`, 1–2 nodes), using pinned community modules.

```bash
make eks-init       # terraform init (downloads providers/modules)
make eks-validate   # terraform validate
make eks-plan       # terraform plan (needs AWS creds; no changes)
# make eks-apply    # GATED: only with explicit approval (EKS costs money)
make eks-destroy    # teardown everything
```

Code + `validate` are complete (2026-09-06). `plan`/`apply` are gated on AWS
credentials and explicit user approval. See
[terraform/README.md](terraform/README.md).

## Phase 3 add-ons — teardown & cost control (P3-06)

EKS is destroyed as a first-class action so demo costs never linger:

```bash
make eks-plan-destroy   # preview what destroy would remove
make eks-destroy        # terraform destroy -auto-approve
make kind-down          # delete the local kind cluster
make eks-destroy-all    # EKS + kind teardown
```

See [docs/cost-control.md](docs/cost-control.md) for the cost rules and the
post-demo checklist.

## License

MIT — see [LICENSE](LICENSE).
