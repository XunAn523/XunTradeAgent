"""Versioned, transport-neutral event contracts used by the transactional outbox."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any, Mapping

from platforms.shared.kernel.ids import new_uuid7


@dataclass(frozen=True, slots=True)
class EventEnvelope:
    event_id: str
    event_type: str
    schema_version: int
    occurred_at: datetime
    correlation_id: str
    dedup_key: str
    payload: Mapping[str, Any]
    tenant_id: str | None = None
    causation_id: str | None = None

    @classmethod
    def create(
        cls,
        event_type: str,
        payload: Mapping[str, Any],
        *,
        correlation_id: str | None = None,
        causation_id: str | None = None,
        dedup_key: str,
        tenant_id: str | None = None,
        schema_version: int = 1,
    ) -> "EventEnvelope":
        if not event_type.endswith(f".v{schema_version}"):
            raise ValueError("event_type must end with its schema version, for example '.v1'")
        if not dedup_key:
            raise ValueError("dedup_key is required")
        return cls(
            event_id=new_uuid7(),
            event_type=event_type,
            schema_version=schema_version,
            occurred_at=datetime.now(timezone.utc),
            correlation_id=correlation_id or new_uuid7(),
            causation_id=causation_id,
            dedup_key=dedup_key,
            payload=dict(payload),
            tenant_id=tenant_id,
        )

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value["occurred_at"] = self.occurred_at.isoformat()
        return value
