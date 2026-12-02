"""Read-only evidence tools, provenance records, and deterministic evidence storage."""

from __future__ import annotations

import json
import math
import re
import subprocess
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import clickhouse_connect
import psycopg
import redis

from ops_copilot.health import CollectorConfig

PROMQL = {
    "api_p95_latency": (
        "histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket[5m])))"
    ),
    "api_error_rate": (
        '(sum(rate(http_requests_total{status=~"5.."}[5m])) or vector(0)) '
        "/ (sum(rate(http_requests_total[5m])) or vector(1))"
    ),
    "pipeline_freshness": "pipeline_freshness_seconds",
    "kafka_raw_rate": ('sum(rate(kafka_topic_partition_current_offset{topic="clicks.raw"}[1m]))'),
    "dlq_depth": 'sum(kafka_topic_end_offset{topic="clicks.dlq"})',
}

POSTGRES_QUERIES = {
    "pool_usage": (
        "SELECT count(*)::float / "
        "NULLIF(current_setting('max_connections')::int, 0) "
        "FROM pg_stat_activity"
    ),
    "active_sessions": (
        "SELECT count(*) FROM pg_stat_activity WHERE state IS DISTINCT FROM 'idle'"
    ),
    "wait_event": (
        "SELECT wait_event, count(*) AS sessions FROM pg_stat_activity "
        "WHERE wait_event IS NOT NULL GROUP BY wait_event ORDER BY sessions DESC"
    ),
    "curated_page_views_freshness": (
        "SELECT EXTRACT(EPOCH FROM (now() - MAX(window_start))) FROM curated.page_views_1m"
    ),
    "curated_campaign_stats_freshness": (
        "SELECT EXTRACT(EPOCH FROM (now() - MAX(window_start))) FROM curated.campaign_stats_1m"
    ),
}

CLICKHOUSE_QUERIES = {
    "olap_clicks_row_count": "SELECT count() FROM olap.clicks FINAL",
    "olap_page_views_row_count": "SELECT count() FROM olap.page_views_1m FINAL",
    "olap_clicks_freshness": ("SELECT dateDiff('second', max(ts), now()) FROM olap.clicks FINAL"),
    "olap_page_views_freshness": (
        "SELECT dateDiff('second', max(window_start), now()) FROM olap.page_views_1m FINAL"
    ),
}

K8S_KINDS = frozenset({"deployment", "pod", "statefulset", "job"})
LOG_SERVICES = frozenset({"producer", "spark-submit", "api", "kafka", "postgres", "clickhouse"})
SENSITIVE_KEY_RE = re.compile(r"(password|secret|token|authorization|api[_-]?key)", re.I)


class EvidenceError(ValueError):
    """Raised when a tool call violates the read-only evidence contract."""


@dataclass(frozen=True, slots=True)
class ToolSpec:
    name: str
    source: str
    description: str
    allowed_arguments: frozenset[str]


TOOL_SPECS = {
    spec.name: spec
    for spec in (
        ToolSpec(
            "query_prometheus",
            "prometheus",
            "Run an allowlisted PromQL query.",
            frozenset({"query_id"}),
        ),
        ToolSpec(
            "query_postgres",
            "postgres",
            "Run an allowlisted read-only PostgreSQL query.",
            frozenset({"query_id"}),
        ),
        ToolSpec(
            "query_clickhouse",
            "clickhouse",
            "Run an allowlisted read-only ClickHouse query.",
            frozenset({"query_id"}),
        ),
        ToolSpec(
            "get_k8s_state",
            "kubernetes",
            "Read one allowlisted Kubernetes workload state.",
            frozenset({"kind", "name"}),
        ),
        ToolSpec(
            "get_recent_logs",
            "logs",
            "Read a bounded log tail for an allowlisted service.",
            frozenset({"service", "tail"}),
        ),
        ToolSpec(
            "get_redis_health",
            "redis",
            "Read Redis ping or sanitized stats.",
            frozenset({"query_id"}),
        ),
    )
}


class EvidenceExecutor:
    """Execute only named, read-only evidence operations."""

    def __init__(self, config: CollectorConfig | None = None) -> None:
        self.config = config or CollectorConfig.from_env()

    def execute(self, call: dict[str, Any]) -> dict[str, Any]:
        tool = call.get("tool")
        if tool not in TOOL_SPECS:
            raise EvidenceError(f"tool {tool!r} is not allowlisted")
        arguments = call.get("arguments", {})
        if not isinstance(arguments, dict):
            raise EvidenceError("tool arguments must be an object")
        extra = set(arguments) - TOOL_SPECS[tool].allowed_arguments
        if extra:
            raise EvidenceError(f"unsupported arguments for {tool}: {sorted(extra)}")

        handlers = {
            "query_prometheus": self._query_prometheus,
            "query_postgres": self._query_postgres,
            "query_clickhouse": self._query_clickhouse,
            "get_k8s_state": self._get_k8s_state,
            "get_recent_logs": self._get_recent_logs,
            "get_redis_health": self._get_redis_health,
        }
        try:
            value, unit, summary = handlers[tool](arguments)
        except EvidenceError:
            raise
        except Exception as exc:
            raise EvidenceError(f"{tool} failed: {exc}") from exc
        return {
            "status": "available",
            "tool": tool,
            "source": TOOL_SPECS[tool].source,
            "value": sanitize(value),
            "unit": unit,
            "summary": sanitize(summary),
        }

    def _query_prometheus(self, arguments: dict[str, Any]) -> tuple[Any, str, str]:
        query_id = _query_id(arguments, PROMQL, "query_id")
        url = (
            self.config.prometheus_url.rstrip("/")
            + "/api/v1/query?"
            + urlencode({"query": PROMQL[query_id]})
        )
        payload = self._get_json(url)
        result = payload.get("data", {}).get("result", [])
        if payload.get("status") != "success" or not result:
            raise EvidenceError(f"Prometheus returned no data for {query_id}")
        value = float(result[0]["value"][1])
        if math.isnan(value) or math.isinf(value):
            raise EvidenceError(f"Prometheus returned non-finite data for {query_id}")
        return value, "scalar", f"Prometheus query {query_id} returned {value}"

    def _query_postgres(self, arguments: dict[str, Any]) -> tuple[Any, str, str]:
        query_id = _query_id(arguments, POSTGRES_QUERIES, "query_id")
        with psycopg.connect(self.config.postgres_dsn) as conn:
            rows = conn.execute(POSTGRES_QUERIES[query_id]).fetchall()
        if len(rows) == 1 and len(rows[0]) == 1:
            value: Any = rows[0][0]
        else:
            value = [list(row) for row in rows]
        return value, "query_result", f"PostgreSQL query {query_id} completed"

    def _query_clickhouse(self, arguments: dict[str, Any]) -> tuple[Any, str, str]:
        query_id = _query_id(arguments, CLICKHOUSE_QUERIES, "query_id")
        client = clickhouse_connect.get_client(
            host=self.config.clickhouse_host,
            port=self.config.clickhouse_port,
            username=self.config.clickhouse_user,
            password=self.config.clickhouse_password,
            database=self.config.clickhouse_database,
        )
        try:
            rows = client.query(CLICKHOUSE_QUERIES[query_id]).result_rows
        finally:
            client.close()
        value = rows[0][0] if len(rows) == 1 and len(rows[0]) == 1 else rows
        return value, "query_result", f"ClickHouse query {query_id} completed"

    def _get_k8s_state(self, arguments: dict[str, Any]) -> tuple[Any, str, str]:
        kind = arguments.get("kind")
        name = arguments.get("name")
        if kind not in K8S_KINDS or not _safe_name(name):
            raise EvidenceError("Kubernetes kind/name is not allowlisted")
        result = subprocess.run(
            [
                "kubectl",
                "get",
                kind,
                name,
                "-n",
                self.config.kubernetes_namespace,
                "-o",
                "json",
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=self.config.timeout_seconds + 5,
        )
        if result.returncode != 0:
            raise EvidenceError(result.stderr.strip() or "kubectl get failed")
        document = json.loads(result.stdout)
        status = document.get("status", {})
        value = sanitize(
            {
                "kind": document.get("kind"),
                "name": document.get("metadata", {}).get("name"),
                "phase": status.get("phase"),
                "ready_replicas": status.get("readyReplicas"),
                "replicas": document.get("spec", {}).get("replicas"),
                "conditions": status.get("conditions", []),
            }
        )
        return value, "state", f"Kubernetes {kind}/{name} state captured"

    def _get_recent_logs(self, arguments: dict[str, Any]) -> tuple[Any, str, str]:
        service = arguments.get("service")
        tail = arguments.get("tail", 50)
        if service not in LOG_SERVICES or not isinstance(tail, int) or not 1 <= tail <= 500:
            raise EvidenceError("log service/tail is not allowlisted")
        result = subprocess.run(
            [
                "docker",
                "compose",
                "logs",
                "--timestamps",
                "--no-color",
                "--tail",
                str(tail),
                service,
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=self.config.timeout_seconds + 5,
        )
        if result.returncode != 0:
            raise EvidenceError(result.stderr.strip() or "docker compose logs failed")
        lines = [line for line in result.stdout.splitlines() if not SENSITIVE_KEY_RE.search(line)]
        return sanitize("\n".join(lines[-tail:])), "log_tail", f"{service} log tail captured"

    def _get_redis_health(self, arguments: dict[str, Any]) -> tuple[Any, str, str]:
        query_id = arguments.get("query_id", "ping")
        if query_id not in {"ping", "stats"}:
            raise EvidenceError("redis query_id must be ping or stats")
        client = redis.Redis(
            host=self.config.redis_host,
            port=self.config.redis_port,
            socket_timeout=self.config.timeout_seconds,
            decode_responses=True,
        )
        try:
            if query_id == "ping":
                return bool(client.ping()), "boolean", "Redis ping completed"
            info = client.info(section="stats")
        finally:
            client.close()
        safe_keys = ("instantaneous_ops_per_sec", "keyspace_hits", "keyspace_misses")
        return {key: info.get(key) for key in safe_keys}, "stats", "Redis stats captured"

    def _get_json(self, url: str) -> dict[str, Any]:
        request = Request(url, headers={"Accept": "application/json"})
        with urlopen(request, timeout=self.config.timeout_seconds) as response:
            payload = json.loads(response.read().decode("utf-8"))
        if not isinstance(payload, dict):
            raise EvidenceError("expected a JSON object")
        return payload


class EvidenceStore:
    """In-memory evidence bundle with optional JSON persistence."""

    def __init__(self, incident_id: str, path: Path | None = None) -> None:
        self.incident_id = incident_id
        self.path = path
        self.generated_at = datetime.now(UTC).isoformat()
        self.records: list[dict[str, Any]] = []

    def add_fixture(self, fixture_evidence: dict[str, Any], scenario_id: str) -> None:
        for row in fixture_evidence.get("evidence", []):
            self._append(
                {
                    "evidence_ref": row["evidence_ref"],
                    "status": "available",
                    "tool": "fixture",
                    "key": row["key"],
                    "input": {"scenario_id": scenario_id, "key": row["key"]},
                    "source": row["source"],
                    "observed_at": row.get("observed_at", self.generated_at),
                    "value": sanitize(row.get("value")),
                    "unit": row.get("unit"),
                    "summary": sanitize(row["summary"]),
                    "sanitized": True,
                }
            )

    def record_tool_call(
        self,
        call: dict[str, Any],
        executor: EvidenceExecutor,
    ) -> dict[str, Any]:
        evidence_ref = self._next_ref()
        try:
            result = executor.execute(call)
            record = {
                "evidence_ref": evidence_ref,
                **result,
                "input": sanitize(call.get("arguments", {})),
                "observed_at": datetime.now(UTC).isoformat(),
                "sanitized": True,
            }
        except EvidenceError as exc:
            record = {
                "evidence_ref": evidence_ref,
                "status": "gap",
                "tool": call.get("tool", "unknown"),
                "key": _tool_key(call),
                "input": sanitize(call.get("arguments", {})),
                "source": "unknown",
                "observed_at": datetime.now(UTC).isoformat(),
                "value": None,
                "summary": str(exc)[:500],
                "sanitized": True,
            }
        record.setdefault("key", _tool_key(call))
        self._append(record)
        return record

    def bundle(self) -> dict[str, Any]:
        available = sum(record["status"] == "available" for record in self.records)
        gaps = sum(record["status"] == "gap" for record in self.records)
        return {
            "schema_version": "1.0",
            "incident_id": self.incident_id,
            "generated_at": self.generated_at,
            "records": self.records,
            "summary": {
                "total": len(self.records),
                "available": available,
                "gaps": gaps,
                "evidence_refs": [record["evidence_ref"] for record in self.records],
            },
        }

    def write(self) -> dict[str, Any]:
        bundle = self.bundle()
        if self.path:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(json.dumps(bundle, indent=2) + "\n", encoding="utf-8")
        return bundle

    def _next_ref(self) -> str:
        used = {record["evidence_ref"] for record in self.records}
        index = 1
        while f"EV-{index:04d}" in used:
            index += 1
        return f"EV-{index:04d}"

    def _append(self, record: dict[str, Any]) -> None:
        if any(item["evidence_ref"] == record["evidence_ref"] for item in self.records):
            raise EvidenceError(f"duplicate evidence_ref {record['evidence_ref']!r}")
        self.records.append(record)


def validate_tool_call(call: dict[str, Any]) -> None:
    """Validate the static tool contract without executing anything."""

    tool = call.get("tool")
    if tool not in TOOL_SPECS:
        raise EvidenceError(f"tool {tool!r} is not allowlisted")
    arguments = call.get("arguments", {})
    if not isinstance(arguments, dict):
        raise EvidenceError("tool arguments must be an object")
    extra = set(arguments) - TOOL_SPECS[tool].allowed_arguments
    if extra:
        raise EvidenceError(f"unsupported arguments for {tool}: {sorted(extra)}")


def sanitize(value: Any) -> Any:
    """Remove credential-like fields and redact password-like strings."""

    if isinstance(value, dict):
        return {
            key: sanitize(item)
            for key, item in value.items()
            if not SENSITIVE_KEY_RE.search(str(key))
        }
    if isinstance(value, list):
        return [sanitize(item) for item in value]
    if isinstance(value, str):
        return re.sub(r"(?i)(password|token|secret|api[_-]?key)=\S+", r"\1=[redacted]", value)
    return value


def import_fixture_evidence(
    scenario_id: str,
    evidence_document: dict[str, Any],
    output: Path,
) -> dict[str, Any]:
    store = EvidenceStore(incident_id=f"INC-{scenario_id}", path=output)
    store.add_fixture(evidence_document, scenario_id)
    return store.write()


def _query_id(arguments: dict[str, Any], allowed: dict[str, str], field: str) -> str:
    query_id = arguments.get(field)
    if query_id not in allowed:
        raise EvidenceError(f"unknown {field} {query_id!r}")
    return query_id


def _safe_name(value: Any) -> bool:
    return isinstance(value, str) and bool(re.fullmatch(r"[a-z0-9][a-z0-9.-]*", value))


def _tool_key(call: dict[str, Any]) -> str:
    arguments = call.get("arguments", {})
    if isinstance(arguments, dict) and arguments.get("query_id"):
        return str(arguments["query_id"])
    return str(call.get("tool", "unknown"))
