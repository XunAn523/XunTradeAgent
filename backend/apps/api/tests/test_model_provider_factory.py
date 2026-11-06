from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from platforms.agent_trading_hub.adapters.llm.http_transport import ModelHttpTransport
from platforms.agent_trading_hub.adapters.llm.openai_compatible_engine import (
    OpenAICompatibleTwoStageEngine,
)
from platforms.agent_trading_hub.adapters.llm.provider_factory import (
    ModelProviderEngineFactory,
    provider_definitions_from_environment,
)
from platforms.agent_trading_hub.ports.analysis_engine import EngineStreamDelta
from platforms.shared.kernel.errors import AgentModelProviderNotConfiguredError


def test_provider_factory_supports_multiple_credential_references(monkeypatch) -> None:
    monkeypatch.setenv("PA_FLASH_KEY", "test-pa-key")
    providers = json.dumps(
        [
            {
                "provider_id": "pa_deepseek_flash",
                "adapter": "openai_compatible",
                "base_url": "https://copilot.tencent.com/v2",
                "model": "openclaw_wb/deepseek-v4-flash",
                "api_key_env": "PA_FLASH_KEY",
            },
            {
                "provider_id": "local_openai",
                "adapter": "openai_compatible",
                "base_url": "http://127.0.0.1:8000/v1",
                "model": "local-model",
                "api_key_env": "LOCAL_OPENAI_KEY",
                "json_mode": "json_object",
            },
        ]
    )
    definitions = provider_definitions_from_environment(
        providers_json=providers,
        legacy_provider_id="default",
        legacy_base_url="",
        legacy_model="",
        default_timeout_seconds=45,
        default_max_retries=2,
        default_json_mode="auto",
    )
    factory = ModelProviderEngineFactory(definitions)

    summaries = {item["provider_id"]: item for item in factory.summaries()}
    assert summaries["pa_deepseek_flash"]["credential_configured"] is True
    assert summaries["pa_deepseek_flash"]["request_profile"] == "workbuddy_agent"
    assert summaries["pa_deepseek_flash"]["capabilities"] == {
        "streaming": "REQUIRED",
        "tool_loop": "AVAILABLE",
        "visible_output": "STREAMED",
    }
    assert summaries["local_openai"]["credential_configured"] is False

    pa_engine = factory.resolve("pa_deepseek_flash")
    assert isinstance(pa_engine, OpenAICompatibleTwoStageEngine)
    assert pa_engine._use_json_object is False
    assert pa_engine._request_profile == "workbuddy_agent"
    assert pa_engine._api_model == "deepseek-v4-flash"
    workbuddy_payload = pa_engine._payload([{"role": "user", "content": "{}"}], stream=True)
    assert workbuddy_payload["stream"] is True
    assert "tool_choice" not in workbuddy_payload
    assert workbuddy_payload["model"] == "deepseek-v4-flash"
    with pytest.raises(AgentModelProviderNotConfiguredError):
        factory.resolve("local_openai")


def test_provider_factory_rejects_inline_secrets() -> None:
    with pytest.raises(ValueError, match="api_key_env"):
        provider_definitions_from_environment(
            providers_json=json.dumps(
                [
                    {
                        "provider_id": "unsafe",
                        "base_url": "https://example.test/v1",
                        "model": "example",
                        "api_key": "must-not-be-accepted",
                    }
                ]
            ),
            legacy_provider_id="default",
            legacy_base_url="",
            legacy_model="",
            default_timeout_seconds=45,
            default_max_retries=2,
            default_json_mode="auto",
        )


def test_openai_engine_forwards_visible_sse_content_without_reasoning(monkeypatch) -> None:
    engine = OpenAICompatibleTwoStageEngine(
        base_url="https://llm.example.test/v1",
        api_key="test-only",
        model="test-model",
    )

    def respond(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        assert payload["stream"] is True
        assert request.headers['authorization'] == 'Bearer test-only'
        deltas = [{'reasoning_content': 'hidden test reasoning'},
            {'content': '{"stage":'}, {'content': '"stage1"}'}]
        wire = ''.join('data: ' + json.dumps({'choices': [{'delta': delta}]}) + '\n\n' for delta in deltas)
        class Stream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield (wire + 'data: [DONE]\n\n').encode()
        return httpx.Response(200, headers={'Content-Type': 'text/event-stream'}, stream=Stream())

    monkeypatch.setattr(ModelHttpTransport, '_client',
        lambda self: httpx.AsyncClient(transport=httpx.MockTransport(respond), trust_env=False))
    received: list[str] = []

    async def receive(delta: EngineStreamDelta) -> None:
        received.append(delta.text)

    _response, text = asyncio.run(
        engine._complete([{"role": "user", "content": "{}"}], on_progress=receive)
    )
    assert text == '{"stage":"stage1"}'
    assert received == ['{"stage":', '"stage1"}']
    assert _response['reasoning_char_count'] == len('hidden test reasoning')
