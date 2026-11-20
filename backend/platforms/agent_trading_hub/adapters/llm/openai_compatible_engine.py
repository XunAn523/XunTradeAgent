"""OpenAI-compatible, PA-inspired two-stage LLM analysis engine.

The engine receives only canonical snapshots.  It never imports a market
Provider or broker SDK, which keeps the same contract usable for A shares,
futures, FX, US equities, and crypto once their data adapters emit canonical
bars.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
import httpx

from platforms.agent_trading_hub.adapters.llm.http_transport import ModelHttpTransport, ModelHttpResponseError, decode_json_object

from platforms.agent_trading_hub.application.analysis_validation import (
    validate_decision,
    validate_diagnosis,
)
from platforms.agent_trading_hub.domain.models import AnalysisSnapshot
from platforms.agent_trading_hub.ports.analysis_engine import (
    EngineProgressCallback,
    EngineStageResult,
    EngineStreamDelta,
    IncrementalAnalysisContext,
)
from platforms.shared.kernel.errors import AgentModelUnavailableError, AgentTradeSignalInvalidError


class OpenAICompatibleTwoStageEngine:
    """Sequential Stage 1 diagnosis and Stage 2 decision with bounded retries.

    ``base_url`` accepts either an OpenAI-compatible API root (ending in
    ``/v1``) or the complete ``/chat/completions`` URL. Native async HTTP
    bounds each attempt and releases the actual network connection on cancel.
    """

    engine_id = "openai_compatible_two_stage_v1"

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        model: str,
        timeout_seconds: int = 45,
        max_retries: int = 2,
        max_output_tokens: int = 4096,
        thinking_mode: str = 'provider_default',
        json_mode: str = "auto",
        request_profile: str = "auto",
        request_json: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    ) -> None:
        if not base_url.strip() or not api_key.strip() or not model.strip():
            raise ValueError(
                "AGENT_ANALYSIS_ENGINE=openai_compatible requires AGENT_LLM_BASE_URL, "
                "AGENT_LLM_API_KEY, and AGENT_LLM_MODEL"
            )
        root = base_url.rstrip("/")
        self._endpoint = root if root.endswith("/chat/completions") else f"{root}/chat/completions"
        self._api_key = api_key
        self._model = model
        self._timeout_seconds = timeout_seconds
        self._max_attempts = max(1, max_retries + 1)
        if type(max_output_tokens) is not int or not 128 <= max_output_tokens <= 8192:
            raise ValueError('max_output_tokens must be an integer between 128 and 8192')
        self._max_output_tokens = max_output_tokens
        if not isinstance(thinking_mode, str) or thinking_mode not in {'provider_default', 'enabled', 'disabled'}:
            raise ValueError('thinking_mode must be provider_default, enabled or disabled')
        self._thinking_mode = thinking_mode
        mode = json_mode.casefold().strip()
        if mode not in {"auto", "json_object", "prompt_only"}:
            raise ValueError("AGENT_LLM_JSON_MODE must be 'auto', 'json_object', or 'prompt_only'")
        self._json_mode = mode
        self._use_json_object = mode == "json_object" or (
            mode == "auto" and not self._is_prompt_only_gateway(self._endpoint, model)
        )
        normalized_profile = request_profile.casefold().strip()
        if normalized_profile not in {"auto", "standard", "workbuddy_agent"}:
            raise ValueError("request_profile must be 'auto', 'standard', or 'workbuddy_agent'")
        self._request_profile = self._resolve_request_profile(normalized_profile, self._endpoint, model)
        self._api_model = self._resolve_api_model(model)
        self._request_json = request_json
        self._http = ModelHttpTransport(self._endpoint, api_key, self._api_model, timeout_seconds)

    async def diagnose(
        self,
        snapshot: AnalysisSnapshot,
        objective: str,
        context: IncrementalAnalysisContext,
        on_progress: EngineProgressCallback | None = None,
    ) -> EngineStageResult:
        system = (
            "You are Stage 1 of a research-only market-analysis workflow. "
            "Use only the supplied canonical closed bars. Do not invent live quotes, "
            "orders, positions, or broker state. Return one JSON object and no Markdown."
            " Return only the requested stage1 response. All required_json fields must be "
            "inside the same root object; do not close that object before the last field. "
            "Do not include response_format, type=json_object, or a second stage response."
        )
        request = {
            "objective": objective,
            "snapshot": self._snapshot_context(snapshot),
            "incremental_context": context.to_dict(),
            "required_json": {
                "stage": "stage1",
                "trend": {"direction": "BULLISH|BEARISH|NEUTRAL", "label": "string"},
                "market_structure": "string",
                "volatility": {"label": "string"},
                "key_levels": {"support": "decimal string", "resistance": "decimal string"},
                "confidence": "integer 0..100",
                "quality": "string",
                "source_profile": snapshot.profile.profile,
                "evidence": [
                    {
                        "node_id": "string",
                        "question": "string",
                        "answer": "string",
                        "bar_range": "K20-K1 (only references closed bars)",
                        "reason": "string",
                    }
                ],
            },
        }
        return await self._run_stage(
            stage="stage1",
            system=system,
            request=request,
            validator=lambda payload: validate_diagnosis(snapshot, payload),
            on_progress=on_progress,
        )

    async def decide(
        self,
        snapshot: AnalysisSnapshot,
        objective: str,
        diagnosis: dict[str, object],
        context: IncrementalAnalysisContext,
        on_progress: EngineProgressCallback | None = None,
    ) -> EngineStageResult:
        system = (
            "You are Stage 2 of a research-only market-analysis workflow. "
            "Make a cautious decision from the validated Stage 1 diagnosis and supplied "
            "canonical closed bars. Return one JSON object and no Markdown. "
            "stop_loss_price is mandatory as a field but its value may be null; "
            "take_profits is an optional-price array and may be empty."
            " Return only the requested stage2 response. All required_json fields must be "
            "inside the same root object; do not close that object before the last field. "
            "Do not include response_format, type=json_object, or another JSON object."
        )
        request = {
            "objective": objective,
            "snapshot": self._snapshot_context(snapshot),
            "validated_stage1_diagnosis": diagnosis,
            "strategy_context": list(context.strategy_definitions),
            "experience_entries": list(context.experience_entries),
            "incremental_context": context.to_dict(),
            "required_json": {
                "stage": "stage2",
                "stance": "string",
                "trade_action": "NO_TRADE|ENTER_LONG|ENTER_SHORT",
                "side": "BUY|SELL|null",
                "position_effect": "AUTO",
                "order_kind": "NO_TRADE|LIMIT|MARKET|BREAKOUT",
                "entry_price": "decimal string|null",
                "stop_loss_price": "decimal string|null (field is mandatory)",
                "protection_mode": "PRICE|NO_STOP",
                "take_profits": ["decimal string"],
                "confidence": "integer 0..100",
                "invalidation_condition": "string",
                "decision_trace": [
                    {
                        "node_id": "string",
                        "question": "string",
                        "answer": "string",
                        "bar_range": "K20-K1 (only references closed bars)",
                        "reason": "string",
                    }
                ],
            },
        }
        if context.account_context is not None:
            system+=' This is an owned long-only Paper account. Never propose ENTER_SHORT. Existing protection is managed by the server. Use REDUCE_LONG or EXIT_LONG only for an existing long position; CANCEL_ORDER must reference an existing pending order. All results remain candidates requiring server approval.'
            request['required_json'].update(trade_action='NO_TRADE|ENTER_LONG|REDUCE_LONG|EXIT_LONG|CANCEL_ORDER',
                order_kind='NO_TRADE|LIMIT|MARKET',cancel_order_id='owned pending order id|null',position_effect='OPEN|REDUCE|CLOSE|NONE')
        return await self._run_stage(
            stage="stage2",
            system=system,
            request=request,
            validator=lambda payload: validate_decision(snapshot, diagnosis, payload,account_context=context.account_context),
            on_progress=on_progress,
        )

    async def _run_stage(
        self,
        *,
        stage: str,
        system: str,
        request: dict[str, Any],
        validator: Callable[[dict[str, Any]], dict[str, object]],
        on_progress: EngineProgressCallback | None,
    ) -> EngineStageResult:
        audits: list[dict[str, Any]] = []
        correction: str | None = None
        last_validation_error: AgentTradeSignalInvalidError | None = None
        for attempt in range(1, self._max_attempts + 1):
            response_text = None
            response = None
            messages = [
                {"role": "system", "content": system},
                {
                    "role": "user",
                    "content": json.dumps(
                        {
                            **request,
                            **({"previous_validation_error": correction} if correction else {}),
                        },
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ),
                },
            ]
            try:
                response, response_text = await self._complete(messages, on_progress=on_progress)
                payload = self._parse_object(response_text)
                validation = validator(payload)
            except AgentTradeSignalInvalidError as exc:
                last_validation_error = exc
                correction = "; ".join(str(item) for item in exc.details.get("errors", []))
                audits.append(
                    {
                        "attempt": attempt,
                        "prompt": messages,
                        "response_text": response_text if "response_text" in locals() else None,
                        "usage": response.get('usage', {}) if response else {},
                        "validation": {"status": "failed", "errors": exc.details.get("errors", [])},
                    }
                )
                continue
            except (HTTPError, URLError, TimeoutError, OSError, ValueError, KeyError, json.JSONDecodeError, httpx.HTTPError) as exc:
                transport_detail = self._transport_detail(exc)
                audits.append(
                    {
                        "attempt": attempt,
                        "prompt": messages,
                        "transport_error": type(exc).__name__,
                        "transport_detail": transport_detail,
                        "response_text": response_text,
                        "usage": response.get('usage', {}) if response else {},
                    }
                )
                if attempt == self._max_attempts:
                    raise AgentModelUnavailableError(
                        f"LLM Stage {stage} is unavailable after {attempt} attempt(s)",
                        details={"stage": stage, "last_error": transport_detail, "engine_audit": self._stage_audit(stage, audits)},
                    ) from exc
                continue
            audits.append(
                {
                    "attempt": attempt,
                    "prompt": messages,
                    "response_text": response_text,
                    "usage": response.get("usage", {}),
                    "validation": validation,
                }
            )
            return EngineStageResult(
                payload=payload,
                audit=self._stage_audit(stage, audits),
            )
        assert last_validation_error is not None
        last_validation_error.details["engine_audit"] = self._stage_audit(stage, audits)
        raise last_validation_error

    def _stage_audit(self, stage: str, audits: list[dict[str, Any]]) -> dict[str, Any]:
        return {
            "engine_id": self.engine_id,
            "model": self._model,
            "api_model": self._api_model,
            "endpoint": self._endpoint,
            "request_profile": self._request_profile,
            "json_mode": "json_object" if self._use_json_object else "prompt_only",
            "stage": stage,
            "max_output_tokens": self._max_output_tokens,
            "max_attempts": self._max_attempts,
            "thinking_mode": self._thinking_mode,
            "attempts": audits,
        }

    async def _complete(
        self, messages: list[dict[str, str]], *, on_progress: EngineProgressCallback | None,
    ) -> tuple[dict[str, Any], str]:
        if self._request_json is not None:
            # Bounded, cooperative in-process substitutes only. Runtime model
            # providers use cancellable network IO, never an HTTP worker thread.
            async with asyncio.timeout(self._timeout_seconds):
                response = await asyncio.to_thread(self._request_json, self._payload(messages))
            return self._response_content(response)
        return await self._http.complete(self._payload(messages, stream=True), on_progress)

    def _payload(self, messages: list[dict[str, str]], *, stream: bool = False) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "model": self._api_model,
            "messages": messages,
            "temperature": 0.1,
            "max_tokens": self._max_output_tokens,
        }
        if stream:
            payload["stream"] = True
            if urlsplit(self._endpoint).hostname == 'api.deepseek.com':
                payload['stream_options'] = {'include_usage': True}
        if self._thinking_mode != 'provider_default':
            payload['thinking'] = {'type': self._thinking_mode}
        if self._use_json_object:
            payload["response_format"] = {"type": "json_object"}
        return payload

    @staticmethod
    def _response_content(response: dict[str, Any]) -> tuple[dict[str, Any], str]:
        choices = response["choices"]
        message = choices[0]["message"]
        content = message["content"]
        if isinstance(content, list):
            content = "".join(str(item.get("text", "")) for item in content if isinstance(item, dict))
        if not isinstance(content, str) or not content.strip():
            raise ValueError("LLM response contains no JSON content")
        return response, content

    @staticmethod
    def _resolve_request_profile(profile: str, endpoint: str, model: str) -> str:
        """Infer PA_Agent's WorkBuddy route without coupling it to one key."""
        if profile != "auto":
            return profile
        normalized_endpoint = endpoint.casefold()
        normalized_model = model.casefold().strip()
        if "copilot.tencent.com" in normalized_endpoint and (
            normalized_model == "openclaw_wb" or normalized_model.startswith("openclaw_wb/")
        ):
            return "workbuddy_agent"
        return "standard"

    def _resolve_api_model(self, model: str) -> str:
        if self._request_profile != "workbuddy_agent":
            return model
        normalized = model.strip()
        prefix = "openclaw_wb/"
        if normalized.casefold().startswith(prefix):
            return normalized[len(prefix):].strip() or "auto"
        return "auto" if normalized.casefold() == "openclaw_wb" else normalized

    def _transport_detail(self, error: Exception) -> str:
        """Expose a bounded, secret-free upstream diagnosis to the operator."""
        if isinstance(error, (HTTPError, ModelHttpResponseError)):
            code = error.status if isinstance(error, ModelHttpResponseError) else error.code
            try:
                body = error.body if isinstance(error, ModelHttpResponseError) else error.read(16384).decode("utf-8", errors="replace").strip()
            except OSError:
                body = ""
            if body:
                try:
                    parsed = json.loads(body)
                    if isinstance(parsed, dict):
                        message = parsed.get("message") or parsed.get("msg") or parsed.get("error")
                        if isinstance(message, str):
                            return f"HTTP {code}: {message.replace(self._api_key, '<redacted>')[:240]}"
                except json.JSONDecodeError:
                    pass
            return f"HTTP {code}"
        return f"{type(error).__name__}: {str(error).replace(self._api_key, '<redacted>')[:240]}"

    @staticmethod
    def _parse_object(content: str) -> dict[str, Any]:
        cleaned = content.strip()
        if cleaned.startswith("```"):
            cleaned = cleaned.split("\n", 1)[1] if "\n" in cleaned else ""
            if cleaned.endswith("```"):
                cleaned = cleaned[:-3]
        parsed = decode_json_object(cleaned)
        if not isinstance(parsed, dict):
            raise ValueError("LLM response must be a JSON object")
        return parsed

    @staticmethod
    def _snapshot_context(snapshot: AnalysisSnapshot) -> dict[str, Any]:
        return {
            **snapshot.to_dict(),
            "closed_bars": [bar.to_dict() for bar in snapshot.closed_bars[-300:]],
            "forming_bar": snapshot.forming_bar.to_dict() if snapshot.forming_bar is not None else None,
        }

    @staticmethod
    def _is_prompt_only_gateway(endpoint: str, model: str) -> bool:
        """Known PA_Agent-compatible routes that reject OpenAI response_format."""
        return "copilot.tencent.com" in endpoint.casefold() or model.casefold().startswith("openclaw_")
