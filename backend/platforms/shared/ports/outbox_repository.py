from __future__ import annotations

from typing import Protocol

from platforms.shared.kernel.events import EventEnvelope


class OutboxRepository(Protocol):
    async def append(
        self,
        event: EventEnvelope,
        *,
        aggregate_type: str,
        aggregate_id: str,
        connection: object | None = None,
    ) -> None: ...
