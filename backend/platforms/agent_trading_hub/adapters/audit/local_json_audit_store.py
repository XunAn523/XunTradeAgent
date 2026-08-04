"""Atomic local JSON audit store inspired by PA_Agent analysis history."""

from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from platforms.agent_trading_hub.domain.models import AnalysisSnapshot


class LocalJsonAgentAuditStore:
    """Write immutable input evidence and append-only per-run JSON artifacts.

    This is an operator-facing audit mirror, not a replacement for PostgreSQL.
    API keys are never passed to this adapter; an LLM audit contains prompts,
    raw model output, normalized results, validation outcomes, and token usage.
    """

    def __init__(self, root: str | Path) -> None:
        self._root = Path(root)
        self._lock = asyncio.Lock()

    async def save_snapshot(self, snapshot: AnalysisSnapshot) -> None:
        payload = {
            "snapshot": snapshot.to_dict(),
            "closed_bars": [bar.to_dict() for bar in snapshot.closed_bars],
            "forming_bar": snapshot.forming_bar.to_dict() if snapshot.forming_bar is not None else None,
        }
        async with self._lock:
            await asyncio.to_thread(
                self._write_if_missing,
                self._root / "snapshots" / f"{snapshot.snapshot_id}.json",
                payload,
            )

    async def append_artifact(
        self,
        run_id: str,
        stage: str,
        artifact_kind: str,
        payload: dict[str, Any],
    ) -> None:
        async with self._lock:
            await asyncio.to_thread(
                self._append,
                self._root / "runs" / f"{run_id}.json",
                stage,
                artifact_kind,
                payload,
            )

    @staticmethod
    def _write_if_missing(path: Path, payload: dict[str, Any]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists():
            return
        LocalJsonAgentAuditStore._atomic_write(path, payload)

    @staticmethod
    def _append(path: Path, stage: str, artifact_kind: str, payload: dict[str, Any]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists():
            document = json.loads(path.read_text(encoding="utf-8"))
        else:
            document = {"run_id": path.stem, "artifacts": []}
        document["artifacts"].append(
            {
                "stage": stage,
                "artifact_kind": artifact_kind,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "payload": payload,
            }
        )
        LocalJsonAgentAuditStore._atomic_write(path, document)

    @staticmethod
    def _atomic_write(path: Path, payload: dict[str, Any]) -> None:
        temporary = path.with_suffix(f"{path.suffix}.{os.getpid()}.tmp")
        temporary.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True),
            encoding="utf-8",
        )
        os.replace(temporary, path)
