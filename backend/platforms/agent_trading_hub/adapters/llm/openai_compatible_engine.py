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
from urllib.request import Request, urlopen

from platforms.agent_trading_hub.application.analysis_validation import (
    validate_decision,
    validate_diagnosis,
)
from platforms.agent_trading_hub.domain.models import AnalysisSnapshot
from platforms.agent_trading_hub.ports.analysis_engine import (
    EngineStageResult,
    IncrementalAnalysisContext,
)
from platforms.shared.kernel.errors import AgentModelUnavailableError, AgentTradeSignalInvalidError


class OpenAICompatibleTwoStageEngine:
    """Sequential Stage 1 diagnosis and Stage 2 decision with bounded retries.

    ``base_url`` accepts either an OpenAI-compatible API root (ending in
    ``/v1``) or the complete ``/chat/completions`` URL.  The HTTP implementation
    deliberately uses the Python standard library to keep the backend's core
    dependency surface small.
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
        json_mode: str = "auto",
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
        mode = json_mode.casefold().strip()
        if mode not in {"auto", "json_object", "prompt_only"}:
            raise ValueError("AGENT_LLM_JSON_MODE must be 'auto', 'json_object', or 'prompt_only'")
        self._json_mode = mode
        self._use_json_object = mode == "json_object" or (
            mode == "auto" and not self._is_prompt_only_gateway(self._endpoint, model)
        )
        self._request_json = request_json

    async def diagnose(
        self,
        snapshot: AnalysisSnapshot,
        objective: str,
        context: IncrementalAnalysisContext,
    ) -> EngineStageResult:
        system = (
            "You are Stage 1 of a research-only market-analysis workflow. "
            "Use only the supplied canonical closed bars. Do not invent live quotes, "
            "orders, positions, or broker state. Return one JSON object and no Markdown."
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
        )

    async def decide(
        self,
        snapshot: AnalysisSnapshot,
        objective: str,
        diagnosis: dict[str, object],
        context: IncrementalAnalysisContext,
    ) -> EngineStageResult:
        system = (
            "You are Stage 2 of a research-only market-analysis workflow. "
            "Make a cautious decision from the validated Stage 1 diagnosis and supplied "
            "canonical closed bars. Return one JSON object and no Markdown. "
            "stop_loss_price is mandatory as a field but its value may be null; "
            "take_profits is an optional-price array and may be empty."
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
        return await self._run_stage(
            stage="stage2",
            system=system,
            request=request,
            validator=lambda payload: validate_decision(snapshot, diagnosis, payload),
        )

    async def _run_stage(
        self,
        *,
        stage: str,
        system: str,
        request: dict[str, Any],
        validator: Callable[[dict[str, Any]], dict[str, object]],
    ) -> EngineStageResult:
        audits: list[dict[str, Any]] = []
        correction: str | None = None
        last_validation_error: AgentTradeSignalInvalidError | None = None
        for attempt in range(1, self._max_attempts + 1):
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
                response, response_text = await self._complete(messages)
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
                        "validation": {"status": "failed", "errors": exc.details.get("errors", [])},
                    }
                )
                continue
            except (HTTPError, URLError, TimeoutError, OSError, ValueError, KeyError, json.JSONDecodeError) as exc:
                audits.append(
                    {
                        "attempt": attempt,
                        "prompt": messages,
                        "transport_error": type(exc).__name__,
                    }
                )
                if attempt == self._max_attempts:
                    raise AgentModelUnavailableError(
                        f"LLM Stage {stage} is unavailable after {attempt} attempt(s)"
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
                audit={
                    "engine_id": self.engine_id,
                    "model": self._model,
                    "endpoint": self._endpoint,
                    "json_mode": "json_object" if self._use_json_object else "prompt_only",
                    "stage": stage,
                    "attempts": audits,
                },
            )
        assert last_validation_error is not None
        raise last_validation_error

    async def _complete(self, messages: list[dict[str, str]]) -> tuple[dict[str, Any], str]:
        payload = {
            "model": self._model,
            "messages": messages,
            "temperature": 0.1,
        }
        if self._use_json_object:
            payload["response_format"] = {"type": "json_object"}
        response = await asyncio.to_thread(self._post_json, payload)
        choices = response["choices"]
        message = choices[0]["message"]
        content = message["content"]
        if isinstance(content, list):
            content = "".join(str(item.get("text", "")) for item in content if isinstance(item, dict))
        if not isinstance(content, str) or not content.strip():
            raise ValueError("LLM response contains no JSON content")
        return response, content

    def _post_json(self, payload: dict[str, Any]) -> dict[str, Any]:
        if self._request_json is not None:
            return self._request_json(payload)
        request = Request(
            self._endpoint,
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Authorization": f"Bearer {self._api_key}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            method="POST",
        )
        with urlopen(request, timeout=self._timeout_seconds) as response:  # noqa: S310 - explicit configured endpoint
            return json.loads(response.read().decode("utf-8"))

    @staticmethod
    def _parse_object(content: str) -> dict[str, Any]:
        cleaned = content.strip()
        if cleaned.startswith("```"):
            cleaned = cleaned.split("\n", 1)[1] if "\n" in cleaned else ""
            if cleaned.endswith("```"):
                cleaned = cleaned[:-3]
        parsed = json.loads(cleaned)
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
