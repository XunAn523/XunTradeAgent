from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from platforms.shared.runtime.database import local_config_enabled, resolve_database_url


_LOCAL_ENV_KEYS = frozenset({
    'WORKFLOW_A_ENABLED', 'WORKFLOW_LLM_ENABLED', 'WORKFLOW_PAPER_ENABLED', 'WORKFLOW_COMPUTE_DIR',
    'WORKFLOW_B_ENABLED','WORKFLOW_B_MODEL_METADATA',
    "XUNTRADE_STACK_PROFILE", "EXECUTION_MODE", "TASK_DISPATCH_BACKEND", "REDIS_COORDINATION_URL",
    "CATALOG_BACKEND",
    "WATCHLIST_BACKEND",
    "DATABASE_URL",
    "MARKET_CACHE_BACKEND",
    "REDIS_URL",
    "AGENT_RUN_BACKEND",
    "AGENT_ANALYSIS_ENGINE",
    "AGENT_LLM_BASE_URL",
    "AGENT_LLM_API_KEY",
    "AGENT_LLM_MODEL",
    "AGENT_LLM_TIMEOUT_SECONDS",
    "AGENT_LLM_MAX_RETRIES",
    "AGENT_LLM_MAX_OUTPUT_TOKENS",
    "AGENT_LLM_THINKING_MODE",
    "AGENT_LLM_JSON_MODE",
    "AGENT_LLM_ACTIVE_PROVIDER",
    "AGENT_LLM_PROVIDERS_JSON",
    "AGENT_AUDIT_DIR",
    "MARKET_FACT_STORE",
    "CLICKHOUSE_URL",
    "CLICKHOUSE_USER",
    "CLICKHOUSE_PASSWORD",
    "MVP_RESEARCH_BACKEND",
    "ARTIFACT_STORE",
    "ARTIFACT_LOCAL_DIR",
    "S3_ENDPOINT_URL",
    "S3_BUCKET",
    "S3_ACCESS_KEY",
    "S3_SECRET_KEY",
    "TRADING_STATE_BACKEND",
    "STRATEGY_STATE_BACKEND",
    "MARKET_INGESTION_BACKEND",
    "FACTOR_MINING_ENABLED",
    "EVENT_PUBLISHING_ENABLED",
    "CONSUMER_REPLAY_ENABLED",
    "PAPER_STRATEGY_ROUTING_ENABLED",
    "PAPER_MATCHING_GROUP_ID",
    "FLINK_NORMALIZER_GROUP_ID",
    "FLINK_REST_URL",
    "KAFKA_BOOTSTRAP_SERVERS",
    "PAPER_FACT_WAIT_SECONDS",
    "PAPER_FACT_MAX_ATTEMPTS",
    "PAPER_FACT_TIMEOUT_SECONDS",
})


def _load_local_environment(directory: Path | None = None) -> None:
    """Load explicit local .env, then legacy/process/registry fallbacks.

    On Windows, a long-lived PowerShell may predate a newly saved user
    environment variable. Reading the explicitly allowlisted values from
    ``HKCU\\Environment`` keeps local startup deterministic without requiring
    a credential to be copied into a project file or Git.
    """
    if not local_config_enabled():
        return
    directory = directory or Path(__file__).resolve().parents[2]
    for filename, override in (('.env', True), ('.env.local', False)):
        try:
            lines = (directory / filename).read_text(encoding='utf-8-sig').splitlines()
        except FileNotFoundError:
            continue
        for raw_line in lines:
            line = raw_line.strip()
            if not line or line.startswith('#') or '=' not in line:
                continue
            key, value = line.split('=', 1)
            key, value = key.strip(), value.strip()
            if key not in _LOCAL_ENV_KEYS:
                continue
            if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
                value = value[1:-1]
            if override:
                os.environ[key] = value
            else:
                os.environ.setdefault(key, value)
    if os.name != "nt":
        return
    try:
        import winreg

        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as registry:
            for key in _LOCAL_ENV_KEYS:
                if key in os.environ:
                    continue
                try:
                    value, _ = winreg.QueryValueEx(registry, key)
                except FileNotFoundError:
                    continue
                if isinstance(value, str) and value.strip():
                    os.environ.setdefault(key, value.strip())
    except OSError:
        # The backend remains portable to restricted Windows environments.
        return


@dataclass(frozen=True, slots=True)
class MarketGatewaySettings:
    cache_backend: str = "memory"
    redis_url: str = "redis://localhost:6379/0"
    catalog_backend: str = "seeded"
    watchlist_backend: str = "memory"
    database_url: str = ""
    provider_rate_per_second: float = 2.0
    provider_burst: float = 4.0
    provider_max_inflight: int = 4
    provider_failure_threshold: int = 5
    provider_circuit_break_seconds: int = 60
    market_fact_store: str = "disabled"
    clickhouse_url: str = "http://localhost:8123"
    clickhouse_user: str = "xuntradeagent"
    clickhouse_password: str = "xuntradeagent_dev_only"
    market_ingestion_backend: str = "disabled"
    flink_rest_url: str = "http://localhost:8082"

    @classmethod
    def from_environment(cls) -> "MarketGatewaySettings":
        _load_local_environment()
        from platforms.shared.runtime.stack import StackSettings
        StackSettings.from_environment()
        catalog_backend = os.getenv("CATALOG_BACKEND", "seeded").casefold()
        watchlist_backend = os.getenv(
            "WATCHLIST_BACKEND",
            "postgres" if catalog_backend == "postgres" else "memory",
        ).casefold()
        market_ingestion_backend = os.getenv("MARKET_INGESTION_BACKEND", "disabled").casefold()
        return cls(
            cache_backend=os.getenv("MARKET_CACHE_BACKEND", "memory").casefold(),
            redis_url=os.getenv("REDIS_URL", "redis://localhost:6379/0"),
            catalog_backend=catalog_backend,
            watchlist_backend=watchlist_backend,
            database_url=resolve_database_url(
                required=catalog_backend == "postgres"
                or watchlist_backend == "postgres"
                or market_ingestion_backend == "postgres"
            ),
            provider_rate_per_second=float(os.getenv("PROVIDER_RATE_PER_SECOND", "2")),
            provider_burst=float(os.getenv("PROVIDER_BURST", "4")),
            provider_max_inflight=int(os.getenv("PROVIDER_MAX_INFLIGHT", "4")),
            provider_failure_threshold=int(os.getenv("PROVIDER_FAILURE_THRESHOLD", "5")),
            provider_circuit_break_seconds=int(os.getenv("PROVIDER_CIRCUIT_BREAK_SECONDS", "60")),
            market_fact_store=os.getenv("MARKET_FACT_STORE", "disabled").casefold(),
            clickhouse_url=os.getenv("CLICKHOUSE_URL", "http://localhost:8123"),
            clickhouse_user=os.getenv("CLICKHOUSE_USER", "xuntradeagent"),
            clickhouse_password=os.getenv("CLICKHOUSE_PASSWORD", "xuntradeagent_dev_only"),
            market_ingestion_backend=market_ingestion_backend,
            flink_rest_url=os.getenv("FLINK_REST_URL","http://localhost:8082"),
        )
