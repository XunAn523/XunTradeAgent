from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


_LOCAL_ENV_KEYS = frozenset({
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
    "AGENT_LLM_JSON_MODE",
    "AGENT_LLM_ACTIVE_PROVIDER",
    "AGENT_LLM_PROVIDERS_JSON",
    "AGENT_AUDIT_DIR",
})


def _load_local_environment() -> None:
    """Load optional ignored development overrides without replacing real process env."""
    env_file = Path(__file__).resolve().parents[2] / ".env.local"
    try:
        lines = env_file.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return
    for raw_line in lines:
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if key not in _LOCAL_ENV_KEYS:
            continue
        os.environ.setdefault(key, value.strip().strip('"').strip("'"))


@dataclass(frozen=True, slots=True)
class MarketGatewaySettings:
    cache_backend: str = "memory"
    redis_url: str = "redis://localhost:6379/0"
    catalog_backend: str = "seeded"
    watchlist_backend: str = "memory"
    database_url: str = "postgresql://xuntradeagent:xuntradeagent_dev_only@localhost:5432/xuntradeagent"
    provider_rate_per_second: float = 1.0
    provider_burst: float = 2.0
    provider_max_inflight: int = 4
    provider_failure_threshold: int = 5
    provider_circuit_break_seconds: int = 60

    @classmethod
    def from_environment(cls) -> "MarketGatewaySettings":
        _load_local_environment()
        catalog_backend = os.getenv("CATALOG_BACKEND", "seeded").casefold()
        return cls(
            cache_backend=os.getenv("MARKET_CACHE_BACKEND", "memory").casefold(),
            redis_url=os.getenv("REDIS_URL", "redis://localhost:6379/0"),
            catalog_backend=catalog_backend,
            watchlist_backend=os.getenv(
                "WATCHLIST_BACKEND",
                "postgres" if catalog_backend == "postgres" else "memory",
            ).casefold(),
            database_url=os.getenv(
                "DATABASE_URL",
                "postgresql://xuntradeagent:xuntradeagent_dev_only@localhost:5432/xuntradeagent",
            ),
            provider_rate_per_second=float(os.getenv("PROVIDER_RATE_PER_SECOND", "1")),
            provider_burst=float(os.getenv("PROVIDER_BURST", "2")),
            provider_max_inflight=int(os.getenv("PROVIDER_MAX_INFLIGHT", "4")),
            provider_failure_threshold=int(os.getenv("PROVIDER_FAILURE_THRESHOLD", "5")),
            provider_circuit_break_seconds=int(os.getenv("PROVIDER_CIRCUIT_BREAK_SECONDS", "60")),
        )
