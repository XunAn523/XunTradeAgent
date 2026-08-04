from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal, ROUND_HALF_UP
from typing import Any

from platforms.agent_trading_hub.domain.models import AnalysisSnapshot


@dataclass(frozen=True, slots=True)
class PriceActionOutcome:
    diagnosis: dict[str, Any]
    decision: dict[str, Any]
    signal_draft: dict[str, Any]


class PAAgentPriceActionAdapter:
    """Deterministic PA-style two-stage adapter for the first backend MVP.

    The adapter preserves PA_Agent's Stage 1 market diagnosis → Stage 2 decision
    separation and EMA/ATR-based evidence approach, while retaining Decimal data
    and canonical bars.  It deliberately has no database, Provider, LLM, or
    Broker dependency.
    """

    policy_version = "pa-price-action-mvp-v1"

    def evaluate(self, snapshot: AnalysisSnapshot, objective: str) -> PriceActionOutcome:
        bars = snapshot.closed_bars
        if not bars:
            raise ValueError("a closed-bar snapshot is required for price action analysis")
        closes = [bar.close for bar in bars]
        highs = [bar.high for bar in bars]
        lows = [bar.low for bar in bars]
        latest = bars[-1]
        ema_fast = self._ema(closes, 6)
        ema_slow = self._ema(closes, 20)
        atr = self._atr(highs, lows, closes, 14)
        support = min(lows[-min(20, len(lows)) :])
        resistance = max(highs[-min(20, len(highs)) :])
        direction = self._direction(latest.close, ema_fast, ema_slow)
        confidence = self._confidence(direction, latest.close, ema_fast, ema_slow, len(bars))
        volatility = self._volatility_label(atr, latest.close)
        stage_one_trace = [
            {
                "node_id": "1.1",
                "question": "已闭合输入是否足以分析？",
                "answer": "是",
                "bar_range": f"K{min(20, len(bars))}-K1",
                "reason": f"已验证 {len(bars)} 根闭合 {snapshot.timeframe} K线。",
            },
            {
                "node_id": "2.1",
                "question": "均线与最新收盘价指向何种结构？",
                "answer": {"BULLISH": "偏多", "BEARISH": "偏空", "NEUTRAL": "等待"}[direction],
                "bar_range": "K20-K1" if len(bars) >= 20 else f"K{len(bars)}-K1",
                "reason": f"EMA6={self._price(ema_fast)}，EMA20={self._price(ema_slow)}，最新收盘={self._price(latest.close)}。",
            },
        ]
        diagnosis = {
            "stage": "stage1",
            "objective": objective,
            "trend": {
                "direction": direction,
                "label": {"BULLISH": "偏多", "BEARISH": "偏空", "NEUTRAL": "中性等待"}[direction],
                "ema_fast": self._price(ema_fast),
                "ema_slow": self._price(ema_slow),
            },
            "market_structure": "高低点与均线结构一致" if direction != "NEUTRAL" else "均线与价格未形成一致方向",
            "volatility": {"label": volatility, "atr_14": self._price(atr)},
            "key_levels": {"support": self._price(support), "resistance": self._price(resistance)},
            "confidence": confidence,
            "quality": snapshot.quality_status,
            "source_profile": snapshot.profile.profile,
            "evidence": stage_one_trace,
        }

        action, side = self._action(direction, len(bars))
        entry = self._tick(latest.close)
        distance = self._risk_distance(atr, latest.close)
        if action == "NO_TRADE":
            stop_loss: Decimal | None = None
            take_profits: list[str] = []
            protection_mode = "NO_STOP"
            order_kind = "NO_TRADE"
            decision_confidence = min(confidence, 45)
            stance = "等待更清晰的已闭合结构"
        elif action == "ENTER_LONG":
            stop_loss = self._tick(entry - distance)
            take_profits = [self._price(self._tick(entry + distance * Decimal("2")))]
            protection_mode = "PRICE"
            order_kind = "LIMIT"
            decision_confidence = confidence
            stance = "观察后偏多"
        else:
            stop_loss = self._tick(entry + distance)
            take_profits = [self._price(self._tick(entry - distance * Decimal("2")))]
            protection_mode = "PRICE"
            order_kind = "LIMIT"
            decision_confidence = confidence
            stance = "观察后偏空"
        stage_two_trace = [
            {
                "node_id": "9.0",
                "question": "结构方向是否形成可观察条件？",
                "answer": "是" if action != "NO_TRADE" else "等待",
                "bar_range": "K20-K1" if len(bars) >= 20 else f"K{len(bars)}-K1",
                "reason": f"Stage 1 方向为 {direction}，置信度 {confidence}/100。",
            },
            {
                "node_id": "10.1",
                "question": "是否可确定保护止损锚点？",
                "answer": "是" if stop_loss is not None else "不适用",
                "bar_range": "K14-K1" if len(bars) >= 14 else f"K{len(bars)}-K1",
                "reason": f"ATR14={self._price(atr)}；止损字段始终存在。",
            },
            {
                "node_id": "10.3",
                "question": "收益风险结构是否可审阅？",
                "answer": "是" if action != "NO_TRADE" else "等待",
                "bar_range": "K1",
                "reason": "本结果是非可执行研究信号，未计算账户仓位。",
            },
        ]
        trace = stage_one_trace + stage_two_trace
        trace_hash = hashlib.sha256(
            json.dumps(trace, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        decision = {
            "stage": "stage2",
            "stance": stance,
            "trade_action": action,
            "side": side,
            "position_effect": "AUTO",
            "order_kind": order_kind,
            "entry_price": self._price(entry) if action != "NO_TRADE" else None,
            "stop_loss_price": self._price(stop_loss) if stop_loss is not None else None,
            "protection_mode": protection_mode,
            "take_profits": take_profits,
            "confidence": decision_confidence,
            "invalidation_condition": (
                f"收盘价跌破 {self._price(stop_loss)}" if action == "ENTER_LONG" and stop_loss is not None
                else f"收盘价突破 {self._price(stop_loss)}" if action == "ENTER_SHORT" and stop_loss is not None
                else "等待后续闭合 K 线确认"
            ),
            "decision_trace": trace,
            "decision_trace_hash": trace_hash,
        }
        signal_draft = {
            "trade_action": action,
            "side": side,
            "position_effect": "AUTO",
            "order_kind": order_kind,
            "entry_price": decision["entry_price"],
            "stop_loss_price": decision["stop_loss_price"],
            "protection_mode": protection_mode,
            "take_profits": take_profits,
            "confidence": decision_confidence,
            "decision_trace_hash": trace_hash,
            "expires_at": (snapshot.as_of + self._expiry(snapshot.timeframe)).isoformat(),
        }
        return PriceActionOutcome(diagnosis=diagnosis, decision=decision, signal_draft=signal_draft)

    @staticmethod
    def _ema(values: list[Decimal], period: int) -> Decimal:
        if not values:
            return Decimal("0")
        if len(values) < period:
            return sum(values, Decimal("0")) / Decimal(len(values))
        previous = sum(values[:period], Decimal("0")) / Decimal(period)
        multiplier = Decimal("2") / Decimal(period + 1)
        for value in values[period:]:
            previous = value * multiplier + previous * (Decimal("1") - multiplier)
        return previous

    @staticmethod
    def _atr(highs: list[Decimal], lows: list[Decimal], closes: list[Decimal], period: int) -> Decimal:
        if not highs:
            return Decimal("0")
        ranges: list[Decimal] = []
        for index, (high, low) in enumerate(zip(highs, lows)):
            previous_close = closes[index - 1] if index else None
            parts = [high - low]
            if previous_close is not None:
                parts.extend((abs(high - previous_close), abs(low - previous_close)))
            ranges.append(max(parts))
        active_period = min(period, len(ranges))
        value = sum(ranges[:active_period], Decimal("0")) / Decimal(active_period)
        for item in ranges[active_period:]:
            value = (value * Decimal(active_period - 1) + item) / Decimal(active_period)
        return value

    @staticmethod
    def _direction(close: Decimal, fast: Decimal, slow: Decimal) -> str:
        if fast > slow and close >= fast:
            return "BULLISH"
        if fast < slow and close <= fast:
            return "BEARISH"
        return "NEUTRAL"

    @staticmethod
    def _confidence(direction: str, close: Decimal, fast: Decimal, slow: Decimal, count: int) -> int:
        if direction == "NEUTRAL":
            return 42
        spread = abs(fast - slow) / close if close else Decimal("0")
        bonus = min(18, int(spread * Decimal("10000")))
        maturity = 8 if count >= 20 else 0
        return min(86, 56 + bonus + maturity)

    @staticmethod
    def _volatility_label(atr: Decimal, close: Decimal) -> str:
        ratio = atr / close if close else Decimal("0")
        if ratio < Decimal("0.008"):
            return "低波动"
        if ratio < Decimal("0.020"):
            return "中等波动"
        return "高波动"

    @staticmethod
    def _action(direction: str, count: int) -> tuple[str, str | None]:
        if count < 20 or direction == "NEUTRAL":
            return "NO_TRADE", None
        if direction == "BULLISH":
            return "ENTER_LONG", "BUY"
        return "ENTER_SHORT", "SELL"

    @staticmethod
    def _risk_distance(atr: Decimal, close: Decimal) -> Decimal:
        fallback = close * Decimal("0.02")
        return max(atr * Decimal("1.5"), fallback)

    @staticmethod
    def _tick(value: Decimal) -> Decimal:
        return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    @staticmethod
    def _price(value: Decimal) -> str:
        return format(value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP), "f")

    @staticmethod
    def _expiry(timeframe: str) -> timedelta:
        return {
            "1m": timedelta(minutes=5),
            "5m": timedelta(minutes=20),
            "15m": timedelta(hours=1),
            "30m": timedelta(hours=2),
            "1h": timedelta(hours=4),
            "4h": timedelta(hours=12),
            "1d": timedelta(days=2),
            "1month": timedelta(days=35),
        }.get(timeframe, timedelta(days=1))
