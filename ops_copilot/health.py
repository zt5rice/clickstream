"""Collect asset health from clickstream telemetry and deterministic fixtures."""

from __future__ import annotations

import json
import math
import os
import re
import subprocess
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import clickhouse_connect
import psycopg
from kafka import KafkaAdminClient

from ops_copilot.contracts import validate_health_snapshot

REPO_ROOT = Path(__file__).resolve().parents[1]
TIMESTAMP_RE = re.compile(
    r"\b(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}"
    r"(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2}))\b"
)


class SourceError(RuntimeError):
    """Raised when a health source cannot produce a trusted measurement."""


@dataclass(frozen=True, slots=True)
class CollectorConfig:
    api_url: str = "http://localhost:8000"
    prometheus_url: str = "http://localhost:9090"
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_user: str = "click"
    postgres_password: str = "click"
    postgres_db: str = "clickstream"
    clickhouse_host: str = "localhost"
    clickhouse_port: int = 8123
    clickhouse_user: str = "click"
    clickhouse_password: str = "click"
    clickhouse_database: str = "olap"
    redis_host: str = "localhost"
    redis_port: int = 6379
    kafka_bootstrap_servers: str = "localhost:9092"
    kubernetes_namespace: str = "clickstream"
    timeout_seconds: float = 5.0
    artifact_max_age_seconds: int = 3600
    soda_results_path: Path = REPO_ROOT / "quality" / "target" / "quality-results.json"
    dbt_results_path: Path = REPO_ROOT / "dbt" / "target" / "run_results.json"

    @classmethod
    def from_env(cls) -> CollectorConfig:
        return cls(
            api_url=os.environ.get("CLICKSTREAM_API_URL", "http://localhost:8000"),
            prometheus_url=os.environ.get("PROMETHEUS_URL", "http://localhost:9090"),
            postgres_host=os.environ.get("POSTGRES_HOST", "localhost"),
            postgres_port=int(os.environ.get("POSTGRES_PORT", "5432")),
            postgres_user=os.environ.get("POSTGRES_USER", "click"),
            postgres_password=os.environ.get("POSTGRES_PASSWORD", "click"),
            postgres_db=os.environ.get("POSTGRES_DB", "clickstream"),
            clickhouse_host=os.environ.get("CLICKHOUSE_HOST", "localhost"),
            clickhouse_port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
            clickhouse_user=os.environ.get("CLICKHOUSE_USER", "click"),
            clickhouse_password=os.environ.get("CLICKHOUSE_PASSWORD", "click"),
            clickhouse_database=os.environ.get("CLICKHOUSE_DATABASE", "olap"),
            redis_host=os.environ.get("REDIS_HOST", "localhost"),
            redis_port=int(os.environ.get("REDIS_PORT", "6379")),
            kafka_bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            kubernetes_namespace=os.environ.get("KUBERNETES_NAMESPACE", "clickstream"),
            timeout_seconds=float(os.environ.get("OPS_COPILOT_TIMEOUT_SECONDS", "5")),
            artifact_max_age_seconds=int(
                os.environ.get("OPS_COPILOT_ARTIFACT_MAX_AGE_SECONDS", "3600")
            ),
            soda_results_path=Path(
                os.environ.get(
                    "OPS_COPILOT_SODA_RESULTS",
                    str(REPO_ROOT / "quality" / "target" / "quality-results.json"),
                )
            ),
            dbt_results_path=Path(
                os.environ.get(
                    "OPS_COPILOT_DBT_RESULTS",
                    str(REPO_ROOT / "dbt" / "target" / "run_results.json"),
                )
            ),
        )

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} "
            f"user={self.postgres_user} password={self.postgres_password} "
            f"dbname={self.postgres_db} connect_timeout={max(1, int(self.timeout_seconds))}"
        )


class HealthSource(Protocol):
    def collect(self, asset_id: str, check: dict[str, Any]) -> Any:
        """Return a JSON-scalar measurement or raise ``SourceError``."""


class FixtureSource:
    """Generate threshold-compliant values for deterministic baseline tests."""

    def collect(self, asset_id: str, check: dict[str, Any]) -> Any:
        del asset_id
        threshold = check["threshold"]
        operator = threshold["operator"]
        value = threshold["value"]

        if operator == "eq":
            return value
        if operator == "ne":
            if isinstance(value, bool):
                return not value
            return value + 1
        if operator in {"gt", "gte"}:
            return value + 1 if operator == "gt" else value
        if operator in {"lt", "lte"}:
            return value - 1 if operator == "lt" else value
        raise SourceError(f"unsupported fixture threshold operator {operator!r}")


class LiveSource:
    """Read-only live source adapters for clickstream health checks."""

    POSTGRES_COLUMNS = {
        "curated.page_views_1m": ("window_start", "page", "device", "views", "users"),
        "curated.campaign_stats_1m": (
            "window_start",
            "campaign_id",
            "events",
            "views",
            "clicks",
            "conversions",
            "users",
        ),
    }
    CLICKHOUSE_COLUMNS = {
        "olap.clicks": (
            "event_id",
            "event_type",
            "user_id",
            "session_id",
            "ts",
            "page",
            "device",
            "region",
            "campaign_id",
            "referrer",
        ),
        "olap.page_views_1m": ("window_start", "page", "device", "views", "users"),
    }

    def __init__(self, config: CollectorConfig | None = None) -> None:
        self.config = config or CollectorConfig.from_env()

    def collect(self, asset_id: str, check: dict[str, Any]) -> Any:
        source = check["source"]
        if source == "api":
            return self._api_ready()
        if source == "prometheus":
            return self._prometheus_value(check)
        if source == "kafka":
            return self._kafka_topic_exists(check)
        if source == "logs":
            return self._producer_age_seconds()
        if source == "postgres":
            return self._postgres_value(check)
        if source == "clickhouse":
            return self._clickhouse_value(check)
        if source == "soda":
            return self._soda_quality_ratio(check)
        if source == "dbt":
            return self._dbt_quality_ratio()
        if source == "kubernetes":
            return self._kubernetes_ready(check)
        raise SourceError(f"unsupported live source {source!r} for {asset_id!r}")

    def _api_ready(self) -> bool:
        payload = self._get_json(self.config.api_url.rstrip("/") + "/ready")
        if not payload:
            raise SourceError("API readiness response is empty")
        booleans = [value for value in payload.values() if isinstance(value, bool)]
        return bool(booleans) and all(booleans)

    def _prometheus_value(self, check: dict[str, Any]) -> float:
        query = str(check["query_ref"])
        url = (
            self.config.prometheus_url.rstrip("/") + "/api/v1/query?" + urlencode({"query": query})
        )
        payload = self._get_json(url)
        if payload.get("status") != "success":
            raise SourceError(f"Prometheus query failed: {payload.get('error', 'unknown')}")
        result = payload.get("data", {}).get("result", [])
        if not result:
            raise SourceError(f"Prometheus query returned no data for {query!r}")
        raw_value = result[0].get("value", [None, None])[1]
        try:
            value = float(raw_value)
        except (TypeError, ValueError) as exc:
            raise SourceError(f"Prometheus returned non-numeric value {raw_value!r}") from exc
        if math.isnan(value):
            if check["kind"] in {"latency", "error_rate"}:
                return 0.0
            raise SourceError(f"Prometheus returned NaN for {query!r}")
        if math.isinf(value):
            raise SourceError(f"Prometheus returned infinity for {query!r}")
        return value

    def _kafka_topic_exists(self, check: dict[str, Any]) -> bool:
        topic = str(check["query_ref"]).removeprefix("kafka:topic:")
        admin = KafkaAdminClient(
            bootstrap_servers=self.config.kafka_bootstrap_servers,
            client_id="ops-copilot-health",
            request_timeout_ms=max(1000, int(self.config.timeout_seconds * 1000)),
        )
        try:
            return topic in set(admin.list_topics())
        finally:
            admin.close()

    def _producer_age_seconds(self) -> float:
        result = subprocess.run(
            [
                "docker",
                "compose",
                "logs",
                "--timestamps",
                "--no-color",
                "--tail",
                "80",
                "producer",
            ],
            cwd=REPO_ROOT,
            check=False,
            capture_output=True,
            text=True,
            timeout=self.config.timeout_seconds + 5,
        )
        if result.returncode != 0:
            raise SourceError(result.stderr.strip() or "docker compose logs failed")
        timestamps = [match for match in TIMESTAMP_RE.findall(result.stdout)]
        if not timestamps:
            raise SourceError("producer logs contain no timestamped output")
        latest = max(_parse_timestamp(value) for value in timestamps)
        return max(0.0, (datetime.now(UTC) - latest).total_seconds())

    def _postgres_value(self, check: dict[str, Any]) -> float:
        check_id = str(check["check_id"])
        table = _table_for_check(check_id)
        with psycopg.connect(self.config.postgres_dsn) as conn:
            if check["kind"] == "freshness":
                latest = conn.execute(f"SELECT MAX(window_start) FROM {table}").fetchone()[0]
                if latest is None:
                    raise SourceError(f"{table} contains no freshness timestamp")
                return _freshness_seconds(_as_utc(latest))
            if check["kind"] == "volume":
                if check_id == "dbt.daily_marts.row_count":
                    row = conn.execute(
                        "SELECT "
                        "(SELECT COUNT(*) FROM curated.daily_page_summary) + "
                        "(SELECT COUNT(*) FROM curated.daily_campaign_summary)"
                    ).fetchone()
                else:
                    row = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
                return float(row[0])
            if check["kind"] == "schema":
                expected = self.POSTGRES_COLUMNS[table]
                schema, table_name = table.split(".", 1)
                rows = conn.execute(
                    """
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = %s AND table_name = %s
                    """,
                    (schema, table_name),
                ).fetchall()
                actual = {row[0] for row in rows}
                return len(set(expected) & actual) / len(expected)
        raise SourceError(f"unsupported PostgreSQL check {check_id!r}")

    def _clickhouse_value(self, check: dict[str, Any]) -> float:
        table = _table_for_check(str(check["check_id"]))
        client = clickhouse_connect.get_client(
            host=self.config.clickhouse_host,
            port=self.config.clickhouse_port,
            username=self.config.clickhouse_user,
            password=self.config.clickhouse_password,
            database=self.config.clickhouse_database,
        )
        try:
            if check["kind"] == "freshness":
                timestamp_column = "ts" if table == "olap.clicks" else "window_start"
                value = client.query(
                    f"SELECT max({timestamp_column}) FROM {table} FINAL"
                ).result_rows[0][0]
                if value is None:
                    raise SourceError(f"{table} contains no freshness timestamp")
                return _freshness_seconds(
                    _as_utc(value),
                    window=(table != "olap.clicks"),
                )
            if check["kind"] == "volume":
                value = client.query(f"SELECT count() FROM {table} FINAL").result_rows[0][0]
                return float(value)
            if check["kind"] == "schema":
                expected = self.CLICKHOUSE_COLUMNS[table]
                rows = client.query(
                    "SELECT name FROM system.columns "
                    "WHERE database = {database:String} AND table = {table:String}",
                    parameters={
                        "database": self.config.clickhouse_database,
                        "table": table.split(".", 1)[1],
                    },
                ).result_rows
                actual = {row[0] for row in rows}
                return len(set(expected) & actual) / len(expected)
        finally:
            client.close()
        raise SourceError(f"unsupported ClickHouse check {check['check_id']!r}")

    def _soda_quality_ratio(self, check: dict[str, Any]) -> float:
        document = _load_fresh_artifact(
            self.config.soda_results_path,
            self.config.artifact_max_age_seconds,
            generated_at_key="generated_at",
        )
        table = str(check["query_ref"]).split(":", 1)[1]
        rows = [
            row for row in document.get("checks", []) if str(row.get("table", "")).endswith(table)
        ]
        if not rows:
            raise SourceError(f"Soda report contains no checks for {table!r}")
        passed = sum(1 for row in rows if row.get("status") == "pass")
        return passed / len(rows)

    def _dbt_quality_ratio(self) -> float:
        document = _load_fresh_artifact(
            self.config.dbt_results_path,
            self.config.artifact_max_age_seconds,
            generated_at_key=("metadata", "generated_at"),
        )
        rows = document.get("results", [])
        if not rows:
            raise SourceError("dbt run_results.json contains no results")
        passed = sum(1 for row in rows if row.get("status") in {"pass", "success"})
        return passed / len(rows)

    def _kubernetes_ready(self, check: dict[str, Any]) -> bool:
        kind, name = str(check["query_ref"]).split("/", 1)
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
            raise SourceError(result.stderr.strip() or "kubectl get failed")
        document = json.loads(result.stdout)
        spec_replicas = int(document.get("spec", {}).get("replicas", 1))
        ready_replicas = int(document.get("status", {}).get("readyReplicas", 0))
        return ready_replicas >= spec_replicas

    def _get_json(self, url: str) -> dict[str, Any]:
        request = Request(url, headers={"Accept": "application/json"})
        try:
            with urlopen(request, timeout=self.config.timeout_seconds) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except Exception as exc:
            raise SourceError(f"request failed for {url}: {exc}") from exc
        if not isinstance(payload, dict):
            raise SourceError(f"expected a JSON object from {url}")
        return payload


def evaluate_status(
    kind: str,
    severity: str,
    value: Any,
    threshold: dict[str, Any],
) -> str:
    """Map a measured value to the health contract status."""

    if _meets_threshold(value, threshold):
        return "HEALTHY"
    if kind == "freshness":
        return "STALE"
    if severity == "critical":
        return "FAILED"
    return "DEGRADED"


def collect_health(
    registry: dict[str, Any],
    source: HealthSource,
    collected_at: datetime | None = None,
) -> dict[str, Any]:
    """Collect one snapshot and preserve failures as UNKNOWN."""

    now = collected_at or datetime.now(UTC)
    observed_at = now.isoformat()
    records: list[dict[str, Any]] = []
    evidence_index = 0

    for asset in registry["assets"]:
        for check in asset["checks"]:
            evidence_index += 1
            evidence_ref = f"E{evidence_index}"
            try:
                value = source.collect(asset["asset_id"], check)
                status = evaluate_status(
                    check["kind"],
                    check["severity"],
                    value,
                    check["threshold"],
                )
                reason = _status_reason(check, value, status)
            except Exception as exc:
                value = None
                status = "UNKNOWN"
                reason = f"{type(exc).__name__}: {exc}"[:500]

            record = {
                "asset_id": asset["asset_id"],
                "check_id": check["check_id"],
                "kind": check["kind"],
                "source": check["source"],
                "status": status,
                "observed_at": observed_at,
                "value": value,
                "threshold": check["threshold"],
                "unit": check["unit"],
                "evidence_ref": evidence_ref,
            }
            if reason:
                record["status_reason"] = reason
            records.append(record)

    snapshot = {
        "schema_version": "1.0",
        "snapshot_id": f"snap-{now.strftime('%Y%m%dT%H%M%SZ')}",
        "generated_at": observed_at,
        "registry_version": registry["registry_version"],
        "checks": records,
    }
    validate_health_snapshot(snapshot, registry)
    return snapshot


def _meets_threshold(value: Any, threshold: dict[str, Any]) -> bool:
    operator = threshold["operator"]
    expected = threshold["value"]
    if operator == "eq":
        return value == expected
    if operator == "ne":
        return value != expected
    try:
        left = float(value)
        right = float(expected)
    except (TypeError, ValueError):
        return False
    if operator == "gt":
        return left > right
    if operator == "gte":
        return left >= right
    if operator == "lt":
        return left < right
    if operator == "lte":
        return left <= right
    return False


def _status_reason(check: dict[str, Any], value: Any, status: str) -> str | None:
    if status == "HEALTHY":
        return None
    threshold = check["threshold"]
    observed = "no value" if value is None else str(value)
    return (
        f"{check['check_id']} is {status}: observed {observed} {check['unit']} "
        f"against {threshold['operator']} {threshold['value']}"
    )


def _table_for_check(check_id: str) -> str:
    for table in (
        "curated.page_views_1m",
        "curated.campaign_stats_1m",
        "olap.clicks",
        "olap.page_views_1m",
    ):
        if check_id.startswith(table):
            return table
    if check_id == "dbt.daily_marts.row_count":
        return "curated.daily_page_summary"
    raise SourceError(f"cannot map check {check_id!r} to a table")


def _freshness_seconds(latest: datetime, window: bool = True) -> float:
    now = datetime.now(UTC).replace(tzinfo=None)
    adjusted_latest = latest + timedelta(minutes=1) if window else latest
    age = now - adjusted_latest
    return max(0.0, age.total_seconds())


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _parse_timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _load_fresh_artifact(
    path: Path,
    max_age_seconds: int,
    generated_at_key: str | tuple[str, str],
) -> dict[str, Any]:
    if not path.exists():
        raise SourceError(f"artifact not found: {path}")
    document = json.loads(path.read_text(encoding="utf-8"))
    generated_at: Any = document
    keys = (generated_at_key,) if isinstance(generated_at_key, str) else generated_at_key
    for key in keys:
        if not isinstance(generated_at, dict):
            raise SourceError(f"artifact {path} has no {generated_at_key!r}")
        generated_at = generated_at.get(key)
    if not isinstance(generated_at, str):
        raise SourceError(f"artifact {path} has no generated_at timestamp")
    age_seconds = (datetime.now(UTC) - _parse_timestamp(generated_at)).total_seconds()
    if age_seconds > max_age_seconds:
        raise SourceError(
            f"artifact {path} is stale by {age_seconds:.0f}s (limit {max_age_seconds}s)"
        )
    return document
