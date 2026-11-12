"""Extensible model-provider registry and analysis-engine adapter factory.

Provider definitions intentionally contain only routing metadata and an
environment-variable name. API keys stay outside Git, database records, and
analysis audit payloads.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from platforms.agent_trading_hub.adapters.llm.openai_compatible_engine import (
    OpenAICompatibleTwoStageEngine,
)
from platforms.agent_trading_hub.ports.analysis_engine import TwoStageAnalysisEngine
from platforms.shared.kernel.errors import (
    AgentModelProviderNotConfiguredError,
    AgentModelProviderNotFoundError,
)


_PROVIDER_ID = re.compile(r"^[a-z][a-z0-9_-]{1,63}$")
_ENV_NAME = re.compile(r"^[A-Z][A-Z0-9_]{2,127}$")


@dataclass(frozen=True, slots=True)
class ModelProviderDefinition:
    provider_id: str
    adapter: str
    base_url: str
    model: str
    api_key_env: str
    json_mode: str = "auto"
    request_profile: str = "auto"
    timeout_seconds: int = 45
    max_retries: int = 2
    max_output_tokens: int = 4096
    thinking_mode: str = 'provider_default'

    @classmethod
    def from_dict(
        cls,
        payload: dict[str, Any],
        *,
        default_timeout_seconds: int,
        default_max_retries: int,
        default_json_mode: str,
        default_max_output_tokens: int = 4096,
        default_thinking_mode: str = 'provider_default',
    ) -> "ModelProviderDefinition":
        provider_id = str(payload.get("provider_id", "")).casefold().strip()
        adapter = str(payload.get("adapter", "openai_compatible")).casefold().strip()
        base_url = str(payload.get("base_url", "")).strip().rstrip("/")
        model = str(payload.get("model", "")).strip()
        api_key_env = str(payload.get("api_key_env", "")).strip()
        if not _PROVIDER_ID.fullmatch(provider_id):
            raise ValueError("Each AGENT_LLM_PROVIDERS_JSON provider_id must be lowercase [a-z0-9_-]")
        if not base_url or not model:
            raise ValueError(f"Model provider '{provider_id}' requires base_url and model")
        if not _ENV_NAME.fullmatch(api_key_env):
            raise ValueError(f"Model provider '{provider_id}' requires a valid uppercase api_key_env")
        if "api_key" in payload:
            raise ValueError("AGENT_LLM_PROVIDERS_JSON must use api_key_env, never api_key")
        request_profile = str(payload.get("request_profile", "auto")).casefold().strip()
        if request_profile not in {"auto", "standard", "workbuddy_agent"}:
            raise ValueError(
                f"Model provider '{provider_id}' request_profile must be "
                "'auto', 'standard', or 'workbuddy_agent'"
            )
        token_limit = payload.get('max_output_tokens', default_max_output_tokens)
        if type(token_limit) is not int or not 128 <= token_limit <= 8192:
            raise ValueError('Provider max_output_tokens must be an integer between 128 and 8192')
        thinking_mode = payload.get('thinking_mode', default_thinking_mode)
        if not isinstance(thinking_mode, str) or thinking_mode not in {'provider_default', 'enabled', 'disabled'}:
            raise ValueError('Provider thinking_mode must be provider_default, enabled or disabled')
        return cls(
            provider_id=provider_id,
            adapter=adapter,
            base_url=base_url,
            model=model,
            api_key_env=api_key_env,
            json_mode=str(payload.get("json_mode", default_json_mode)).casefold().strip(),
            request_profile=request_profile,
            timeout_seconds=max(5, int(payload.get("timeout_seconds", default_timeout_seconds))),
            max_retries=max(0, int(payload.get("max_retries", default_max_retries))),
            max_output_tokens=token_limit,
            thinking_mode=thinking_mode,
        )

    def summary(self) -> dict[str, object]:
        request_profile = self.effective_request_profile()
        return {
            "provider_id": self.provider_id,
            "adapter": self.adapter,
            "base_url": self.base_url,
            "model": self.model,
            "json_mode": self.json_mode,
            "request_profile": request_profile,
            "capabilities": self.capabilities(),
            "max_output_tokens": self.max_output_tokens,
            "thinking_mode": self.thinking_mode,
            "credential_configured": bool(_credential_from_environment(self.api_key_env)),
        }

    def effective_request_profile(self) -> str:
        """Resolve the profile once for both the engine and the public catalog."""
        if self.request_profile != "auto":
            return self.request_profile
        normalized_endpoint = self.base_url.casefold()
        normalized_model = self.model.casefold().strip()
        if "copilot.tencent.com" in normalized_endpoint and (
            normalized_model == "openclaw_wb" or normalized_model.startswith("openclaw_wb/")
        ):
            return "workbuddy_agent"
        return "standard"

    def capabilities(self) -> dict[str, str]:
        """A stable, non-secret capability contract consumed by the Agent UI.

        ``REQUIRED`` means a gateway requires that request mode; it does not
        describe credential validity. ``AVAILABLE`` means the adapter does not
        force a tool choice. Registered market and trading tools continue to
        run under the server's audited orchestration until a provider-specific
        tool-call adapter is introduced.
        """
        return {
            "streaming": "REQUIRED" if self.effective_request_profile() == "workbuddy_agent" else "SUPPORTED",
            "tool_loop": "AVAILABLE",
            "visible_output": "STREAMED",
        }


EngineBuilder = Callable[[ModelProviderDefinition, str], TwoStageAnalysisEngine]


class ModelProviderEngineFactory:
    """Lazy provider selection with a registry for future model adapters.

    To add Anthropic, Gemini, a private gateway, or a local inference server,
    register a builder under a new ``adapter`` value. Existing Agent workflow,
    validation, audit, and signal contracts remain unchanged.
    """

    def __init__(self, definitions: tuple[ModelProviderDefinition, ...]) -> None:
        self._definitions = {item.provider_id: item for item in definitions}
        if len(self._definitions) != len(definitions):
            raise ValueError("Model provider ids must be unique")
        self._builders: dict[str, EngineBuilder] = {"openai_compatible": self._build_openai_compatible}
        self._engines: dict[str, TwoStageAnalysisEngine] = {}

    def register_adapter(self, adapter: str, builder: EngineBuilder) -> None:
        normalized = adapter.casefold().strip()
        if not normalized:
            raise ValueError("Model adapter name is required")
        self._builders[normalized] = builder

    def resolve(self, provider_id: str) -> TwoStageAnalysisEngine:
        normalized = provider_id.casefold().strip()
        definition = self._definitions.get(normalized)
        if definition is None:
            raise AgentModelProviderNotFoundError(f"Model provider '{provider_id}' is not registered")
        cached = self._engines.get(normalized)
        if cached is not None:
            return cached
        key = _credential_from_environment(definition.api_key_env)
        if not key:
            raise AgentModelProviderNotConfiguredError(
                f"Model provider '{normalized}' has no credential in {definition.api_key_env}"
            )
        builder = self._builders.get(definition.adapter)
        if builder is None:
            raise AgentModelProviderNotConfiguredError(
                f"Model provider '{normalized}' uses unsupported adapter '{definition.adapter}'"
            )
        engine = builder(definition, key)
        self._engines[normalized] = engine
        return engine

    def summaries(self) -> list[dict[str, object]]:
        return [self._definitions[key].summary() for key in sorted(self._definitions)]

    def config_fingerprint(self,provider_id):
        import hashlib,json
        from dataclasses import asdict
        return hashlib.sha256(json.dumps(asdict(self._definitions[provider_id]),sort_keys=True,separators=(',',':')).encode()).hexdigest()

    @staticmethod
    def _build_openai_compatible(
        definition: ModelProviderDefinition,
        api_key: str,
    ) -> TwoStageAnalysisEngine:
        return OpenAICompatibleTwoStageEngine(
            base_url=definition.base_url,
            api_key=api_key,
            model=definition.model,
            timeout_seconds=definition.timeout_seconds,
            max_retries=definition.max_retries,
            max_output_tokens=definition.max_output_tokens,
            thinking_mode=definition.thinking_mode,
            json_mode=definition.json_mode,
            request_profile=definition.effective_request_profile(),
        )


def provider_definitions_from_environment(
    *,
    providers_json: str,
    legacy_provider_id: str,
    legacy_base_url: str,
    legacy_model: str,
    default_timeout_seconds: int,
    default_max_retries: int,
    default_json_mode: str,
    default_max_output_tokens: int = 4096,
    default_thinking_mode: str = 'provider_default',
) -> tuple[ModelProviderDefinition, ...]:
    """Load secure provider metadata, with one-provider legacy compatibility."""
    raw = providers_json.strip()
    if not raw:
        return (
            ModelProviderDefinition.from_dict(
                {
                    "provider_id": legacy_provider_id or "default",
                    "adapter": "openai_compatible",
                    "base_url": legacy_base_url,
                    "model": legacy_model,
                    "api_key_env": "AGENT_LLM_API_KEY",
                    "json_mode": default_json_mode,
                },
                default_timeout_seconds=default_timeout_seconds,
                default_max_retries=default_max_retries,
                default_json_mode=default_json_mode,
                default_max_output_tokens=default_max_output_tokens,
                default_thinking_mode=default_thinking_mode,
            ),
        )
    parsed = json.loads(raw)
    records = parsed.get("providers") if isinstance(parsed, dict) else parsed
    if not isinstance(records, list) or not records:
        raise ValueError("AGENT_LLM_PROVIDERS_JSON must be a non-empty JSON array or {providers:[...]}")
    if not all(isinstance(item, dict) for item in records):
        raise ValueError("Each AGENT_LLM_PROVIDERS_JSON item must be a JSON object")
    return tuple(
        ModelProviderDefinition.from_dict(
            item,
            default_timeout_seconds=default_timeout_seconds,
            default_max_retries=default_max_retries,
            default_json_mode=default_json_mode,
            default_max_output_tokens=default_max_output_tokens,
            default_thinking_mode=default_thinking_mode,
        )
        for item in records
    )


def _credential_from_environment(name: str) -> str:
    """Resolve a provider-specific key without persisting it in app config.

    The registry intentionally permits arbitrary ``api_key_env`` names. On
    Windows this fallback also supports a backend launched from an older shell
    after the key was saved to the current user's environment registry.
    """
    from platforms.shared.runtime.database import resolve_environment_value
    return resolve_environment_value(name)
