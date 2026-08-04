"""Versioned strategy-file routing for the Agent Stage 2 context."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from platforms.agent_trading_hub.domain.models import AnalysisSnapshot


@dataclass(frozen=True, slots=True)
class StrategyRoute:
    strategy_ids: tuple[str, ...]
    definitions: tuple[dict[str, Any], ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "strategy_ids": list(self.strategy_ids),
            "definitions": list(self.definitions),
        }


class StrategyRouter:
    """Routes canonical market context to checked-in, versioned strategy files.

    The JSON files are deliberately data-only: future strategy repositories can
    replace this adapter without changing the two-stage engine contract.
    """

    _directory = Path(__file__).resolve().parents[1] / "skills" / "price-action-decision" / "strategies"

    def __init__(self, directory: Path | None = None) -> None:
        self._directory = directory or self._directory

    def route(self, snapshot: AnalysisSnapshot, diagnosis: dict[str, Any]) -> StrategyRoute:
        selected: list[dict[str, Any]] = []
        for definition in self._definitions():
            if not definition.get("enabled", False):
                continue
            assets = set(definition.get("asset_classes", []))
            timeframes = set(definition.get("timeframes", []))
            profiles = set(definition.get("source_profiles", []))
            minimum = int(definition.get("minimum_closed_bars", 1))
            if assets and snapshot.asset_class not in assets:
                continue
            if timeframes and snapshot.timeframe not in timeframes:
                continue
            if profiles and snapshot.profile.profile not in profiles:
                continue
            if len(snapshot.closed_bars) < minimum:
                continue
            selected.append(
                {
                    "strategy_id": definition["strategy_id"],
                    "version": definition["version"],
                    "purpose": definition["purpose"],
                    "diagnosed_trend": (diagnosis.get("trend") or {}).get("direction"),
                }
            )
        return StrategyRoute(
            strategy_ids=tuple(item["strategy_id"] for item in selected),
            definitions=tuple(selected),
        )

    def _definitions(self) -> tuple[dict[str, Any], ...]:
        definitions: list[dict[str, Any]] = []
        for path in sorted(self._directory.glob("*.json")):
            payload = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(payload, dict):
                raise ValueError(f"Strategy file '{path.name}' must be a JSON object")
            for required in ("strategy_id", "version", "purpose"):
                if not str(payload.get(required, "")).strip():
                    raise ValueError(f"Strategy file '{path.name}' misses '{required}'")
            definitions.append(payload)
        return tuple(definitions)
