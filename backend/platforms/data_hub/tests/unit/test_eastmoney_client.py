from __future__ import annotations

from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

from platforms.data_hub.adapters.providers.eastmoney_public.client import (
    EastMoneyHttpClient,
    EastMoneyHttpResponse,
    _TransientNetworkError,
)
from platforms.data_hub.adapters.providers.eastmoney_public.endpoints import EastMoneyEndpoint
from platforms.shared.kernel.errors import ProviderUnavailableError


class EastMoneyHttpClientTests(IsolatedAsyncioTestCase):
    async def test_retries_one_transient_network_failure(self) -> None:
        client = EastMoneyHttpClient()
        attempts = 0

        def fetch_once(_: dict[str, str]) -> EastMoneyHttpResponse:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise _TransientNetworkError("temporary connection failure")
            return EastMoneyHttpResponse({"data": {}}, "{}", 8)

        client._fetch_sync = fetch_once  # type: ignore[method-assign]
        with patch(
            "platforms.data_hub.adapters.providers.eastmoney_public.client.asyncio.sleep",
            new=AsyncMock(),
        ):
            response = await client.fetch_kline({"secid": "1.600519"})

        self.assertEqual(attempts, 2)
        self.assertEqual(response.latency_ms, 8)

    async def test_returns_stable_error_after_second_network_failure(self) -> None:
        client = EastMoneyHttpClient()

        def fail(_: dict[str, str]) -> EastMoneyHttpResponse:
            raise _TransientNetworkError("temporary connection failure")

        client._fetch_sync = fail  # type: ignore[method-assign]
        with patch(
            "platforms.data_hub.adapters.providers.eastmoney_public.client.asyncio.sleep",
            new=AsyncMock(),
        ):
            with self.assertRaises(ProviderUnavailableError) as captured:
                await client.fetch_kline({"secid": "1.600519"})

        self.assertEqual(captured.exception.code, "PROVIDER_UNAVAILABLE")

    def test_switches_kline_mirror_before_using_the_async_retry(self) -> None:
        primary = EastMoneyEndpoint("https://primary.example/kline")
        fallback = EastMoneyEndpoint("https://fallback.example/kline")
        client = EastMoneyHttpClient((primary, fallback))
        calls: list[EastMoneyEndpoint] = []

        def fetch_endpoint(
            endpoint: EastMoneyEndpoint, _: dict[str, str]
        ) -> EastMoneyHttpResponse:
            calls.append(endpoint)
            if endpoint is primary:
                raise _TransientNetworkError("connection closed")
            return EastMoneyHttpResponse({"data": {}}, "{}", 8)

        client._fetch_from_endpoint = fetch_endpoint  # type: ignore[method-assign]

        response = client._fetch_sync({"secid": "1.600519"})

        self.assertEqual(calls, [primary, fallback])
        self.assertEqual(response.latency_ms, 8)
