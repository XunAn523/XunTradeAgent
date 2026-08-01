from __future__ import annotations

from typing import Protocol


class ProviderRateLimiter(Protocol):
    """Protects one Provider from excess traffic and repeated upstream failures."""

    async def acquire(self, provider_id: str) -> None: ...

    async def record_success(self, provider_id: str) -> None: ...

    async def record_failure(self, provider_id: str) -> None: ...
