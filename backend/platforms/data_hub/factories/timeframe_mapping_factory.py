from __future__ import annotations

from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.shared.kernel.errors import TimeframeNotSupportedError


class TimeframeMappingFactory:
    def __init__(self) -> None:
        self._mappings: dict[tuple[str, CanonicalTimeframe], str] = {}
        for timeframe, provider_timeframe in {
            CanonicalTimeframe.M1: "1",
            CanonicalTimeframe.M5: "5",
            CanonicalTimeframe.M15: "15",
            CanonicalTimeframe.M30: "30",
            CanonicalTimeframe.H1: "60",
            CanonicalTimeframe.D1: "101",
            CanonicalTimeframe.MONTH1: "103",
        }.items():
            self.register("eastmoney_public", timeframe, provider_timeframe)

    def register(
        self,
        provider_id: str,
        canonical_timeframe: CanonicalTimeframe,
        provider_timeframe: str,
    ) -> None:
        key = (provider_id, canonical_timeframe)
        if not provider_id or not provider_timeframe:
            raise ValueError("provider_id and provider_timeframe are required")
        if key in self._mappings:
            raise ValueError(f"duplicate timeframe mapping registration: {key}")
        self._mappings[key] = provider_timeframe

    def resolve_provider_timeframe(self, provider_id: str, timeframe: CanonicalTimeframe) -> str:
        value = self._mappings.get((provider_id, timeframe))
        if value is None:
            raise TimeframeNotSupportedError(
                f"Provider '{provider_id}' does not expose native timeframe '{timeframe.value}'"
            )
        return value
