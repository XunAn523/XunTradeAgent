from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from apps.market_gateway.config import MarketGatewaySettings


@dataclass(frozen=True, slots=True)
class AgentSettings:
    run_backend: str
    database_url: str
    analysis_engine: str
    llm_base_url: str
    llm_api_key: str
    llm_model: str
    llm_timeout_seconds: int
    llm_max_retries: int
    llm_max_output_tokens: int
    llm_thinking_mode: str
    llm_json_mode: str
    llm_active_provider: str
    llm_providers_json: str
    audit_dir: str

    @classmethod
    def from_environment(cls) -> "AgentSettings":
        market = MarketGatewaySettings.from_environment()
        default_backend = "postgres" if market.catalog_backend == "postgres" else "memory"
        return cls(
            run_backend=os.getenv("AGENT_RUN_BACKEND", default_backend).casefold(),
            database_url=market.database_url,
            analysis_engine=os.getenv("AGENT_ANALYSIS_ENGINE", "deterministic").casefold(),
            llm_base_url=os.getenv("AGENT_LLM_BASE_URL", ""),
            llm_api_key=os.getenv("AGENT_LLM_API_KEY", ""),
            llm_model=os.getenv("AGENT_LLM_MODEL", ""),
            llm_timeout_seconds=max(5, int(os.getenv("AGENT_LLM_TIMEOUT_SECONDS", "45"))),
            llm_max_retries=max(0, int(os.getenv("AGENT_LLM_MAX_RETRIES", "2"))),
            llm_max_output_tokens=int(os.getenv('AGENT_LLM_MAX_OUTPUT_TOKENS', '4096')),
            llm_thinking_mode=os.getenv('AGENT_LLM_THINKING_MODE', 'provider_default').casefold().strip(),
            llm_json_mode=os.getenv("AGENT_LLM_JSON_MODE", "auto").casefold(),
            llm_active_provider=os.getenv("AGENT_LLM_ACTIVE_PROVIDER", "default").casefold(),
            llm_providers_json=os.getenv("AGENT_LLM_PROVIDERS_JSON", ""),
            audit_dir=os.getenv(
                "AGENT_AUDIT_DIR",
                str(Path(__file__).resolve().parents[2] / "var" / "agent_audit"),
            ),
        )
