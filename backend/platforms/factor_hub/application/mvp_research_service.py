"""Executable MVP for factor, strategy, backtest and workspace projections.

The service deliberately consumes only Data Hub canonical cached bars.  It is a
small deterministic search baseline: every candidate, metric and curve is
calculated from the frozen closed-bar snapshot rather than UI fixtures.
"""
from __future__ import annotations

import asyncio
import hashlib
import math
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from platforms.data_hub.application.market_data_collector import MarketDataCollector
from platforms.data_hub.application.query_bars import MarketQueryService
from platforms.data_hub.domain.market_query import BarQuery, CachePolicy
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.domain.data_use import DataUse, require_data_use
from platforms.factor_hub.adapters.alpha_master_runtime import profile as alpha_master_profile
from platforms.factor_hub.application.strategy_runtime import (
    default_entry_rules,
    default_exit_rules,
    normalize_risk_rules,
    positions_for_strategy,
    strategy_signal,
)
from platforms.shared.kernel.errors import CacheMissError
from platforms.shared.kernel.ids import new_uuid7


class ResearchDataPendingError(Exception):
    """The shared collector has been asked to populate the required cache key."""


class ResearchEngineUnavailableError(Exception):
    """Raised when a requested factor engine is not executable in this runtime."""


@dataclass(frozen=True, slots=True)
class _Snapshot:
    snapshot_id: str
    provider_id: str
    instrument_id: str
    timeframe: str
    bars: tuple[dict[str, Any], ...]
    content_hash: str
    created_at: str


def _ema(values: list[float], span: int) -> list[float]:
    alpha = 2.0 / (span + 1.0)
    out: list[float] = []
    current = values[0]
    for value in values:
        current = alpha * value + (1.0 - alpha) * current
        out.append(current)
    return out


def _metrics(positions: list[float], closes: list[float]) -> tuple[dict[str, float], list[float], list[dict[str, Any]]]:
    pnl: list[float] = [0.0]
    equity: list[float] = [1.0]
    trades: list[dict[str, Any]] = []
    previous_direction = 0
    for index in range(1, len(closes)):
        ret = closes[index] / closes[index - 1] - 1.0
        value = positions[index - 1] * ret
        pnl.append(value)
        equity.append(equity[-1] * (1.0 + value))
        direction = 1 if positions[index - 1] > 0.05 else -1 if positions[index - 1] < -0.05 else 0
        if direction != previous_direction:
            trades.append({"index": index, "direction": "LONG" if direction > 0 else "SHORT" if direction < 0 else "FLAT", "price": closes[index], "exposure": round(positions[index - 1], 4)})
            previous_direction = direction
    mean = sum(pnl) / max(len(pnl), 1)
    variance = sum((item - mean) ** 2 for item in pnl) / max(len(pnl) - 1, 1)
    deviation = math.sqrt(variance)
    downside = math.sqrt(sum(min(item, 0.0) ** 2 for item in pnl) / max(len(pnl), 1))
    peak = equity[0]
    max_drawdown = 0.0
    for point in equity:
        peak = max(peak, point)
        max_drawdown = min(max_drawdown, point / peak - 1.0)
    turnover = sum(abs(positions[i] - positions[i - 1]) for i in range(1, len(positions))) / max(len(positions) - 1, 1)
    return ({
        "total_return": round(equity[-1] - 1.0, 6),
        "sharpe": round((mean / deviation * math.sqrt(252)) if deviation > 1e-12 else 0.0, 4),
        "sortino": round((mean / downside * math.sqrt(252)) if downside > 1e-12 else 0.0, 4),
        "max_drawdown": round(max_drawdown, 6),
        "turnover": round(turnover, 6),
    }, equity, trades)


def replay_ohlc_backtest(
    *,
    bars: tuple[dict[str, Any], ...],
    positions: list[float],
    initial_cash: float,
    initial_position: float,
) -> dict[str, Any]:
    """Replay target exposures as cash and units, without look-ahead.

    The factor computed from bar *t* is only executed at bar *t+1*'s open.
    ``initial_position`` is a quantity of the selected instrument and is
    marked at the first bar's open.  This deliberately keeps the fill model
    simple and auditable until market-specific lot, margin, fee and slippage
    adapters are enabled.
    """
    if len(bars) < 2 or len(positions) != len(bars):
        raise ValueError("backtest requires matching closed bars and target exposures")
    if initial_cash < 0:
        raise ValueError("initial_cash must be non-negative")

    first_open = float(Decimal(str(bars[0]["open"])))
    if first_open <= 0:
        raise ValueError("the first bar open must be positive")
    cash = float(initial_cash)
    quantity = float(initial_position)
    initial_equity = cash + quantity * first_open
    if initial_equity <= 0:
        raise ValueError("initial cash and initial position must produce positive equity")

    first_close = float(Decimal(str(bars[0]["close"])))
    equity_curve = [cash + quantity * first_close]
    trades: list[dict[str, Any]] = []
    total_turnover = 0.0

    for index in range(1, len(bars)):
        bar = bars[index]
        open_price = float(Decimal(str(bar["open"])))
        close_price = float(Decimal(str(bar["close"])))
        if open_price <= 0 or close_price <= 0:
            raise ValueError(f"bar {index} contains a non-positive execution price")
        equity_before = cash + quantity * open_price
        if equity_before <= 0:
            raise ValueError(f"equity is non-positive before execution at bar {index}")

        target_exposure = max(-1.0, min(1.0, float(positions[index - 1])))
        target_quantity = target_exposure * equity_before / open_price
        delta_quantity = target_quantity - quantity
        if abs(delta_quantity) > 1e-10:
            cash_before = cash
            quantity_before = quantity
            notional = abs(delta_quantity) * open_price
            cash -= delta_quantity * open_price
            quantity = target_quantity
            total_turnover += notional
            side = "BUY" if delta_quantity > 0 else "SELL"
            trades.append(
                {
                    "sequence": len(trades) + 1,
                    "index": index,
                    "open_time": str(bar["open_time"]),
                    "side": side,
                    "direction": "LONG" if quantity > 1e-10 else "SHORT" if quantity < -1e-10 else "FLAT",
                    "quantity": round(abs(delta_quantity), 8),
                    "price": round(open_price, 8),
                    "notional": round(notional, 8),
                    "target_exposure": round(target_exposure, 6),
                    "position_before": round(quantity_before, 8),
                    "position_after": round(quantity, 8),
                    "cash_before": round(cash_before, 8),
                    "cash_after": round(cash, 8),
                }
            )
        equity_curve.append(cash + quantity * close_price)

    returns = [
        equity_curve[index] / equity_curve[index - 1] - 1.0
        for index in range(1, len(equity_curve))
        if abs(equity_curve[index - 1]) > 1e-12
    ]
    mean = sum(returns) / max(len(returns), 1)
    variance = sum((value - mean) ** 2 for value in returns) / max(len(returns) - 1, 1)
    deviation = math.sqrt(variance)
    downside = math.sqrt(sum(min(value, 0.0) ** 2 for value in returns) / max(len(returns), 1))
    peak = equity_curve[0]
    max_drawdown = 0.0
    for equity in equity_curve:
        peak = max(peak, equity)
        max_drawdown = min(max_drawdown, equity / peak - 1.0)
    final_equity = equity_curve[-1]
    metrics = {
        "initial_equity": round(initial_equity, 8),
        "final_equity": round(final_equity, 8),
        "net_profit": round(final_equity - initial_equity, 8),
        "total_return": round(final_equity / initial_equity - 1.0, 8),
        "sharpe": round((mean / deviation * math.sqrt(252)) if deviation > 1e-12 else 0.0, 4),
        "sortino": round((mean / downside * math.sqrt(252)) if downside > 1e-12 else 0.0, 4),
        "max_drawdown": round(max_drawdown, 8),
        "turnover": round(total_turnover / initial_equity, 8),
        "trade_count": len(trades),
        "buy_count": sum(1 for trade in trades if trade["side"] == "BUY"),
        "sell_count": sum(1 for trade in trades if trade["side"] == "SELL"),
    }
    return {
        "metrics": metrics,
        "equity_curve": [round(value, 8) for value in equity_curve],
        "trades": trades,
        "final_cash": round(cash, 8),
        "final_position": round(quantity, 8),
    }


def _coefficient_summary(values: list[float], positions: list[float]) -> dict[str, float | str]:
    """Expose factor values and AlphaMaster-compatible target exposure."""
    latest_value = values[-1]
    latest_exposure = positions[-1]
    mean = sum(values) / max(len(values), 1)
    variance = sum((value - mean) ** 2 for value in values) / max(len(values), 1)
    direction = "LONG" if latest_exposure > 0.05 else "SHORT" if latest_exposure < -0.05 else "FLAT"
    return {
        "latest_factor_value": round(latest_value, 8),
        "target_exposure": round(latest_exposure, 6),
        "mean": round(mean, 8),
        "stddev": round(math.sqrt(variance), 8),
        "positive_ratio": round(sum(1 for value in values if value > 0) / max(len(values), 1), 6),
        "direction": direction,
    }


class MvpResearchService:
    """In-process execution baseline with immutable in-memory artifacts.

    The service is intentionally kept behind application APIs so the store can
    be replaced by the PostgreSQL/worker adapters without changing clients.
    """

    def __init__(self, query_bars: MarketQueryService, collector: MarketDataCollector) -> None:
        self._query_bars = query_bars
        self._collector = collector
        self._lock = asyncio.Lock()
        self._snapshots: dict[str, _Snapshot] = {}
        self._runs: dict[str, dict[str, Any]] = {}
        self._factors: dict[str, dict[str, Any]] = {}
        self._strategies: dict[str, dict[str, Any]] = {}
        self._backtests: dict[str, dict[str, Any]] = {}

    @staticmethod
    def deterministic_run_from_snapshot(
        *,
        provider_id: str,
        instrument_id: str,
        timeframe: CanonicalTimeframe,
        snapshot_id: str,
        snapshot_hash: str,
        created_at: str,
        bars: tuple[dict[str, Any], ...],
        engine_id: str = "deterministic_baseline_v1",
    ) -> dict[str, Any]:
        """Pure deterministic calculation over an already frozen snapshot.

        The persistent research service calls this method after reading a
        verified Parquet artifact.  Keeping computation free of cache and
        in-process lifecycle state prevents the factor path from silently
        treating a UI cache page as its source of truth.
        """
        if engine_id != "deterministic_baseline_v1":
            raise ResearchEngineUnavailableError("Only the legacy deterministic calculation is available here; use the F1 contract for formal research")
        if len(bars) < 40:
            raise ValueError("at least 40 closed canonical bars are required for a factor run")
        closes = [float(Decimal(item["close"])) for item in bars]
        fast, slow = _ema(closes, 6), _ema(closes, 20)
        momentum = [0.0 if i < 5 else closes[i] / closes[i - 5] - 1.0 for i in range(len(closes))]
        mean_reversion = [0.0 if slow[i] == 0 else -(closes[i] / slow[i] - 1.0) for i in range(len(closes))]
        formulas = [
            ("EMA_SPREAD(CLOSE, 6, 20)", [(fast[i] - slow[i]) / max(abs(slow[i]), 1e-9) for i in range(len(closes))], "trend_moving_average"),
            ("MOMENTUM(CLOSE, 5)", momentum, "momentum_price"),
            ("NEG_DEVIATION(CLOSE, EMA20)", mean_reversion, "mean_reversion_volatility"),
        ]
        candidates: list[dict[str, Any]] = []
        for formula, raw, family in formulas:
            positions = [math.tanh(value * 12.0) for value in raw]
            metrics, equity, trades = _metrics(positions, closes)
            factor_id = f"fac_{hashlib.sha256((snapshot_hash + formula).encode()).hexdigest()[:12]}"
            candidates.append({
                "factor_id": factor_id,
                "revision": 1,
                "formula": formula,
                "family": family,
                "engine_id": engine_id,
                "state": "DRAFT", "validation_origin": "LEGACY", "validation_state": "NOT_RUN", "can_publish": False,
                "metrics": metrics,
                "coefficient_summary": _coefficient_summary(raw, positions),
                "coefficient_series": [round(value, 8) for value in raw],
                "equity_curve": [round(value, 6) for value in equity],
                "trades": trades,
                "snapshot_id": snapshot_id,
                "snapshot_hash": snapshot_hash,
                "positions": positions,
            })
        candidates.sort(key=lambda item: item["metrics"]["sharpe"], reverse=True)
        run_id = new_uuid7()
        return {
            "run_id": run_id,
            "state": "COMPLETED",
            "engine_id": engine_id,
            "provider_id": provider_id,
            "instrument_id": instrument_id,
            "timeframe": timeframe.value,
            "snapshot_id": snapshot_id,
            "snapshot_hash": snapshot_hash,
            "created_at": created_at,
            "candidates": candidates,
            "events": [
                {"sequence": 1, "type": "snapshot_resolved", "message": f"resolved {len(bars)} closed canonical bars from immutable snapshot"},
                {"sequence": 2, "type": "completed", "message": "completed deterministic constrained factor baseline search"},
            ],
        }

    async def create_factor_run(
        self,
        provider_id: str,
        instrument_id: str,
        timeframe: CanonicalTimeframe,
        bar_limit: int,
        engine_id: str = "deterministic_baseline_v1",
        train_steps: int = 24,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        require_data_use(provider_id, DataUse.FACTOR)
        if engine_id != "deterministic_baseline_v1":
            raise ResearchEngineUnavailableError("AlphaMaster is NOT_ENABLED for new searches; historical reports remain readable")
        query = BarQuery(provider_id, instrument_id, timeframe, limit=min(max(bar_limit, 40), 10_000), include_forming=False, cache_policy=CachePolicy.CACHE_ONLY)
        try:
            result = await self._query_bars.execute(query)
        except CacheMissError as exc:
            await self._collector.request_bars(query)
            raise ResearchDataPendingError() from exc
        bars = tuple(bar.to_dict() for bar in result.bars if bar.is_closed)
        if len(bars) < 40:
            raise ValueError("至少需要 40 根已收盘 K 线才能执行因子 MVP 搜索")
        encoded = repr(bars).encode("utf-8")
        snapshot = _Snapshot(new_uuid7(), provider_id, instrument_id, timeframe.value, bars, hashlib.sha256(encoded).hexdigest(), datetime.now(timezone.utc).isoformat())
        closes = [float(Decimal(item["close"])) for item in bars]
        fast, slow = _ema(closes, 6), _ema(closes, 20)
        momentum = [0.0 if i < 5 else closes[i] / closes[i - 5] - 1.0 for i in range(len(closes))]
        mean_reversion = [0.0 if slow[i] == 0 else -(closes[i] / slow[i] - 1.0) for i in range(len(closes))]
        formulas = [
            ("EMA_SPREAD(CLOSE, 6, 20)", [(fast[i] - slow[i]) / max(abs(slow[i]), 1e-9) for i in range(len(closes))], "趋势 / 均线"),
            ("MOMENTUM(CLOSE, 5)", momentum, "动量 / 价格"),
            ("NEG_DEVIATION(CLOSE, EMA20)", mean_reversion, "均值回归 / 波动"),
        ]
        candidates: list[dict[str, Any]] = []
        for index, (formula, raw, family) in enumerate(formulas, start=1):
            positions = [math.tanh(value * 12.0) for value in raw]
            metrics, equity, trades = _metrics(positions, closes)
            factor_id = f"fac_{hashlib.sha256((snapshot.content_hash + formula).encode()).hexdigest()[:12]}"
            candidates.append({
                "factor_id": factor_id,
                "revision": 1,
                "formula": formula,
                "family": family,
                "engine_id": engine_id,
                "state": "DRAFT", "validation_origin": "LEGACY", "validation_state": "NOT_RUN", "can_publish": False,
                "metrics": metrics,
                "coefficient_summary": _coefficient_summary(raw, positions),
                "coefficient_series": [round(value, 8) for value in raw],
                "equity_curve": [round(value, 6) for value in equity],
                "trades": trades,
                "snapshot_id": snapshot.snapshot_id,
                "snapshot_hash": snapshot.content_hash,
                "positions": positions,
            })
        candidates.sort(key=lambda item: item["metrics"]["sharpe"], reverse=True)
        run_id = new_uuid7()
        run = {"run_id": run_id, "state": "COMPLETED", "engine_id": engine_id, "provider_id": provider_id, "instrument_id": instrument_id, "timeframe": timeframe.value, "snapshot_id": snapshot.snapshot_id, "snapshot_hash": snapshot.content_hash, "created_at": snapshot.created_at, "candidates": candidates, "events": [{"sequence": 1, "type": "snapshot_created", "message": f"已冻结 {len(bars)} 根已收盘 K 线"}, {"sequence": 2, "type": "completed", "message": "已完成确定性受约束因子基线搜索"}]}
        async with self._lock:
            self._snapshots[snapshot.snapshot_id] = snapshot
            self._runs[run_id] = run
            for candidate in candidates:
                self._factors.setdefault(candidate["factor_id"], candidate)
        return self._public_run(run)

    async def list_runs(self) -> list[dict[str, Any]]:
        async with self._lock:
            return [self._public_run(item) for item in sorted(self._runs.values(), key=lambda item: item["created_at"], reverse=True)]

    async def get_active_factor_run(self) -> dict[str, Any] | None:
        """Keep the recovery API contract available for memory development mode."""
        async with self._lock:
            active = [
                item
                for item in self._runs.values()
                if item.get("state") in {"PENDING", "RUNNING", "CANCELLING"}
            ]
            if not active:
                return None
            newest = max(active, key=lambda item: str(item.get("created_at", "")))
            return self._public_run(newest)

    async def get_run(self, run_id: str) -> dict[str, Any] | None:
        async with self._lock:
            value = self._runs.get(run_id)
            return self._public_run(value) if value else None

    async def list_factors(self) -> list[dict[str, Any]]:
        async with self._lock:
            return [self._public_factor(item) for item in self._factors.values()]

    async def publish_factor(self, factor_id: str) -> dict[str, Any] | None:
        async with self._lock:
            factor = self._factors.get(factor_id)
            if not factor:
                return None
            from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
            raise MiningConflict("Legacy calculations have no independent report; publish an explicit F1 revision instead")

    async def delete_factor(self, factor_id: str) -> dict[str, Any] | None:
        """Remove an unreferenced factor from the transient research catalog."""
        async with self._lock:
            factor = self._factors.get(factor_id)
            if factor is None:
                return None
            if any(strategy.get("factor_id") == factor_id for strategy in self._strategies.values()):
                raise ValueError("该因子已被策略版本引用，不能删除；请先保留策略审计记录或改用其他因子版本。")
            deleted = self._public_factor(factor)
            deleted["state"] = "REVOKED"
            del self._factors[factor_id]
            return deleted

    async def _legacy_create_strategy(self, factor_id: str, name: str) -> dict[str, Any]:
        async with self._lock:
            factor = self._factors.get(factor_id)
            if not factor or factor["state"] != "PUBLISHED":
                raise ValueError("策略只能引用已发布因子版本")
            strategy = {"strategy_id": new_uuid7(), "revision": 1, "name": name.strip() or f"{factor['formula']} 策略", "state": "ACTIVE", "factor_id": factor_id, "snapshot_id": factor["snapshot_id"], "created_at": datetime.now(timezone.utc).isoformat(), "last_signal": self._signal_for_factor(factor)}
            self._strategies[strategy["strategy_id"]] = strategy
            return dict(strategy)

    async def _legacy_list_strategies(self) -> list[dict[str, Any]]:
        async with self._lock:
            return [dict(item) for item in self._strategies.values()]

    async def create_strategy(
        self,
        factor_id: str,
        name: str,
        risk_rules: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        async with self._lock:
            factor = self._factors.get(factor_id)
            if not factor or factor["state"] != "PUBLISHED":
                raise ValueError("strategy requires a published factor revision")
            clean_name = name.strip() or f"{factor['formula']} strategy"
            if any(item["name"].casefold() == clean_name.casefold() for item in self._strategies.values()):
                raise ValueError("strategy name already exists")
            snapshot = self._snapshots.get(factor["snapshot_id"])
            if snapshot is None:
                raise ValueError("strategy input snapshot is unavailable")
            now = datetime.now(timezone.utc).isoformat()
            strategy = {
                "strategy_id": new_uuid7(), "revision": 1, "name": clean_name, "state": "ACTIVE",
                "deployment_channel": "RESEARCH", "factor_id": factor_id, "factor_revision": factor["revision"],
                "snapshot_id": factor["snapshot_id"], "snapshot_hash": snapshot.content_hash,
                "revision_state": "PUBLISHED", "provider_id": snapshot.provider_id,
                "instrument_id": snapshot.instrument_id, "asset_class": snapshot.instrument_id.split(":", 1)[0],
                "timeframe": snapshot.timeframe, "entry_rules": default_entry_rules(), "exit_rules": default_exit_rules(),
                "risk_rules": normalize_risk_rules(risk_rules), "created_at": now, "updated_at": now,
                "last_signal": None, "signals": [], "revision_note": None,
            }
            self._strategies[strategy["strategy_id"]] = strategy
            self._evaluate_memory_strategy(strategy, factor, snapshot)
            return self._public_strategy(strategy)

    async def list_strategies(self) -> list[dict[str, Any]]:
        async with self._lock:
            return [self._public_strategy(item) for item in sorted(self._strategies.values(), key=lambda item: item["created_at"], reverse=True)]

    async def get_strategy(self, strategy_id: str) -> dict[str, Any] | None:
        async with self._lock:
            strategy = self._strategies.get(strategy_id)
            return self._public_strategy(strategy) if strategy else None

    async def set_strategy_state(self, strategy_id: str, state: str) -> dict[str, Any]:
        if state not in {"ACTIVE", "PAUSED", "ARCHIVED"}:
            raise ValueError("strategy state must be ACTIVE, PAUSED or ARCHIVED")
        async with self._lock:
            strategy = self._strategies.get(strategy_id)
            if strategy is None:
                raise ValueError("strategy was not found")
            strategy["state"] = state
            strategy["updated_at"] = datetime.now(timezone.utc).isoformat()
            return self._public_strategy(strategy)

    async def create_strategy_revision(
        self,
        strategy_id: str,
        factor_id: str,
        risk_rules: dict[str, Any] | None,
        note: str | None = None,
    ) -> dict[str, Any]:
        async with self._lock:
            strategy = self._strategies.get(strategy_id)
            factor = self._factors.get(factor_id)
            if strategy is None:
                raise ValueError("strategy was not found")
            if not factor or factor["state"] != "PUBLISHED":
                raise ValueError("strategy revision requires a published factor")
            snapshot = self._snapshots.get(factor["snapshot_id"])
            if snapshot is None:
                raise ValueError("strategy input snapshot is unavailable")
            strategy.update({
                "revision": int(strategy["revision"]) + 1, "factor_id": factor_id,
                "factor_revision": factor["revision"], "snapshot_id": factor["snapshot_id"],
                "snapshot_hash": snapshot.content_hash, "revision_state": "PUBLISHED",
                "provider_id": snapshot.provider_id, "instrument_id": snapshot.instrument_id,
                "asset_class": snapshot.instrument_id.split(":", 1)[0], "timeframe": snapshot.timeframe,
                "risk_rules": normalize_risk_rules(risk_rules), "revision_note": (note or "").strip() or None,
                "updated_at": datetime.now(timezone.utc).isoformat(), "last_signal": None,
            })
            self._evaluate_memory_strategy(strategy, factor, snapshot)
            return self._public_strategy(strategy)

    async def evaluate_strategy(self, strategy_id: str) -> dict[str, Any]:
        async with self._lock:
            strategy = self._strategies.get(strategy_id)
            if strategy is None:
                raise ValueError("strategy was not found")
            if strategy["state"] != "ACTIVE":
                return self._public_strategy(strategy)
            factor = self._factors.get(strategy["factor_id"])
            snapshot = self._snapshots.get(strategy["snapshot_id"])
            if factor is None or snapshot is None:
                raise ValueError("strategy input is unavailable")
            self._evaluate_memory_strategy(strategy, factor, snapshot)
            return self._public_strategy(strategy)

    async def evaluate_active_strategies(self) -> list[dict[str, Any]]:
        async with self._lock:
            results: list[dict[str, Any]] = []
            for strategy in self._strategies.values():
                if strategy["state"] != "ACTIVE":
                    continue
                factor = self._factors.get(strategy["factor_id"])
                snapshot = self._snapshots.get(strategy["snapshot_id"])
                if factor is not None and snapshot is not None:
                    self._evaluate_memory_strategy(strategy, factor, snapshot)
                results.append(self._public_strategy(strategy))
            return results

    async def create_backtest(
        self, mode: str, resource_id: str, initial_cash: float, initial_position: float
    ) -> dict[str, Any]:
        async with self._lock:
            factor: dict[str, Any] | None
            strategy: dict[str, Any] | None = None
            if mode == "strategy":
                strategy = self._strategies.get(resource_id)
                factor = self._factors.get(strategy["factor_id"]) if strategy else None
            else:
                factor = self._factors.get(resource_id)
            if not factor:
                raise ValueError("未找到可回测的因子或策略版本")
            snapshot = self._snapshots.get(factor["snapshot_id"])
            if snapshot is None:
                raise ValueError("backtest input snapshot is unavailable")
            require_data_use(snapshot.provider_id, DataUse.BACKTEST)
            replay = replay_ohlc_backtest(
                bars=snapshot.bars,
                positions=positions_for_strategy(
                    list(factor["positions"]), strategy["entry_rules"], strategy["exit_rules"], strategy["risk_rules"],
                ) if strategy else list(factor["positions"]),
                initial_cash=initial_cash,
                initial_position=initial_position,
            )
            result = {
                "run_id": new_uuid7(), "mode": mode, "resource_id": resource_id, "state": "COMPLETED",
                "engine_version":"legacy-zero-cost-backtest-v1","validation_origin":"LEGACY","independent_test":False,
                "factor_id": factor["factor_id"], "strategy_revision": strategy["revision"] if strategy else None,
                "factor_revision":factor["revision"],
                "snapshot_id": factor["snapshot_id"],
                "snapshot_hash": factor["snapshot_hash"], "initial_cash": initial_cash,
                "initial_position": initial_position, **replay,
                "created_at": datetime.now(timezone.utc).isoformat(), "fill_policy": "next_open_target_exposure_v1",
                "execution_assumptions": {
                    "signal_timing": "factor value from bar t executes at open of bar t+1",
                    "fees": "none", "slippage": "none", "lot_policy": "fractional quantity for MVP",
                    "short_policy": "synthetic unmargined short exposure for MVP",
                },
            }
            self._backtests[result["run_id"]] = result
            return dict(result)

    async def get_backtest(self, run_id: str) -> dict[str, Any] | None:
        async with self._lock:
            value = self._backtests.get(run_id)
            return dict(value) if value else None

    async def overview(self) -> dict[str, Any]:
        async with self._lock:
            return {"factor_runs": len(self._runs), "factors": len(self._factors), "published_factors": sum(1 for item in self._factors.values() if item["state"] == "PUBLISHED"), "strategies": len(self._strategies), "backtests": len(self._backtests), "updated_at": datetime.now(timezone.utc).isoformat()}

    @staticmethod
    def capabilities() -> dict[str, Any]:
        return {
            "validation_origin": "LEGACY", "independently_validated": False, "publication_enabled": False,
            "formal_research_endpoint": "/v1/factor-mining",
            "search_engine": "deterministic_formula_baseline_v1",
            "features": ["CLOSE", "EMA_6", "EMA_20", "MOMENTUM_5"],
            "operators": ["EMA_SPREAD", "MOMENTUM", "NEG_DEVIATION"],
            "coefficient_mapping": "tanh(factor_value * 12) -> target_exposure[-1,1]",
            "requires_closed_bars": True,
            "max_bar_limit": 10_000,
            "alpha_master": {
                "protocol_status": "NOT_ENABLED", "execution": "LEGACY_HISTORY_ONLY",
                "minimum_bars": 40,
                "default_train_steps": 24,
                "maximum_train_steps": 500,
            },
        }

    @staticmethod
    def engine_catalog() -> list[dict[str, object]]:
        alpha = alpha_master_profile().to_dict()
        alpha["runtime_availability"] = alpha["status"]
        alpha["status"] = "UNAVAILABLE"
        alpha["protocol_status"] = "NOT_ENABLED"
        alpha["message"] = "AlphaMaster 尚未通过新搜索预算、独立验证和原公式重算验收；当前只保留历史兼容读取。"
        return [
            {
                "engine_id": "deterministic_baseline_v1",
                "display_name": "确定性公式基线",
                "status": "READY",
                "capabilities": ["EMA / 动量 / 均值回归", "因子系数", "成本前快照回测"],
                "requirements": ["至少 40 根已收盘规范 K 线"],
                "message": "旧公式兼容计算，不是 F1 有限搜索或独立验证，不具备正式发布资格。",
            },
            alpha,
        ]

    @staticmethod
    def _public_strategy(value: dict[str, Any] | None) -> dict[str, Any]:
        if value is None:
            return {}
        return {
            key: value.get(key)
            for key in (
                "strategy_id", "revision", "name", "state", "revision_state", "deployment_channel", "factor_id", "factor_revision",
                "snapshot_id", "snapshot_hash", "provider_id", "instrument_id", "asset_class", "timeframe", "entry_rules", "exit_rules",
                "risk_rules", "revision_note", "created_at", "updated_at", "last_evaluated_at", "last_signal_at", "last_signal",
            )
        } | {"signal_count": len(value.get("signals", [])), "recent_signals": list(value.get("signals", []))[-8:]}

    def _evaluate_memory_strategy(
        self, strategy: dict[str, Any], factor: dict[str, Any], snapshot: _Snapshot,
    ) -> None:
        positions = positions_for_strategy(
            list(factor["positions"]), strategy["entry_rules"], strategy["exit_rules"], strategy["risk_rules"],
        )
        latest_bar = snapshot.bars[-1]
        existing = strategy.get("last_signal")
        if existing and existing.get("bar_open_time") == latest_bar["open_time"] and existing.get("bar_revision") == latest_bar["revision"]:
            strategy["last_evaluated_at"] = datetime.now(timezone.utc).isoformat()
            return
        signal = strategy_signal(
            strategy_id=strategy["strategy_id"], strategy_revision=strategy["revision"], factor_id=factor["factor_id"],
            provider_id=snapshot.provider_id, instrument_id=snapshot.instrument_id,
            asset_class=snapshot.instrument_id.split(":", 1)[0], timeframe=snapshot.timeframe,
            snapshot_id=snapshot.snapshot_id, snapshot_hash=snapshot.content_hash,
            open_time=str(latest_bar["open_time"]), bar_revision=int(latest_bar["revision"]),
            target_exposure=positions[-1], risk_rules=strategy["risk_rules"],
        )
        signal["signal_id"] = new_uuid7()
        strategy["last_signal"] = signal
        strategy.setdefault("signals", []).append(signal)
        strategy["last_evaluated_at"] = signal["generated_at"]
        strategy["last_signal_at"] = signal["generated_at"]
        strategy["updated_at"] = signal["generated_at"]

    @staticmethod
    def _signal_for_factor(factor: dict[str, Any]) -> dict[str, Any]:
        exposure = float(factor["positions"][-1])
        return {"direction": "LONG" if exposure > 0.05 else "SHORT" if exposure < -0.05 else "FLAT", "target_exposure": round(exposure, 4), "factor_id": factor["factor_id"], "revision": factor["revision"], "snapshot_id": factor["snapshot_id"]}

    @staticmethod
    def _public_factor(value: dict[str, Any]) -> dict[str, Any]:
        return {key: value[key] for key in ("factor_id", "revision", "formula", "family", "engine_id", "state", "metrics", "coefficient_summary", "coefficient_series", "equity_curve", "trades", "snapshot_id", "snapshot_hash")} | {
            "validation_origin":value.get("validation_origin","LEGACY"),
            "validation_state":value.get("validation_state","UNKNOWN_LEGACY"),"can_publish":False}

    def _public_run(self, value: dict[str, Any] | None) -> dict[str, Any]:
        if value is None:
            return {}
        public = {
            **{
                key: value[key]
                for key in (
                    "run_id", "state", "provider_id", "instrument_id", "timeframe", "snapshot_id",
                    "snapshot_hash", "created_at", "events",
                )
            },
            "candidates": [self._public_factor(item) for item in value["candidates"]],
        }
        for key in ("engine_id", "train_steps", "training", "message"):
            if key in value:
                public[key] = value[key]
        return public
