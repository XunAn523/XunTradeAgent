"""Isolated AlphaMaster training worker.

The API process never imports AlphaMaster's optional runtime directly.  A
factor run instead starts this short-lived process with a frozen canonical
OHLCV snapshot.  The worker imports the authorised checkout, uses its real
AlphaGPT/StackVM/training loop, and writes progress plus an auditable result
inside the run workspace.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sys
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    temporary = path.with_suffix(f"{path.suffix}.tmp")
    temporary.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    os.replace(temporary, path)


def _finite(value: float, default: float = 0.0) -> float:
    return float(value) if math.isfinite(float(value)) else default


def _safe_series(values: Any) -> list[float]:
    return [_finite(value) for value in values]


def _metrics(positions: list[float], closes: list[float]) -> tuple[dict[str, float], list[float], list[dict[str, Any]]]:
    """Cost-aware summary aligned with AlphaMaster's target-exposure model."""
    if not closes:
        return ({"total_return": 0.0, "sharpe": 0.0, "sortino": 0.0, "max_drawdown": 0.0, "turnover": 0.0}, [], [])
    equity = [1.0]
    pnl = [0.0]
    trades: list[dict[str, Any]] = []
    previous = 0.0
    for index in range(1, min(len(positions), len(closes))):
        ret = closes[index] / closes[index - 1] - 1.0 if closes[index - 1] else 0.0
        target = positions[index - 1]
        turnover = abs(target - previous)
        current = target * ret - turnover * 0.0003
        pnl.append(current)
        equity.append(max(0.0, equity[-1] * (1.0 + current)))
        if abs(target - previous) >= 0.05:
            trades.append(
                {
                    "index": index,
                    "direction": "LONG" if target > 0.05 else "SHORT" if target < -0.05 else "FLAT",
                    "price": round(closes[index], 8),
                    "exposure": round(target, 6),
                }
            )
        previous = target
    mean = sum(pnl) / max(len(pnl), 1)
    deviation = math.sqrt(sum((value - mean) ** 2 for value in pnl) / max(len(pnl) - 1, 1))
    downside = math.sqrt(sum(min(value, 0.0) ** 2 for value in pnl) / max(len(pnl), 1))
    peak = 1.0
    max_drawdown = 0.0
    for point in equity:
        peak = max(peak, point)
        max_drawdown = min(max_drawdown, point / peak - 1.0 if peak else 0.0)
    turnover = sum(abs(positions[index] - positions[index - 1]) for index in range(1, len(positions))) / max(len(positions) - 1, 1)
    return (
        {
            "total_return": round(equity[-1] - 1.0, 8),
            "sharpe": round(mean / deviation * math.sqrt(252) if deviation > 1e-12 else 0.0, 4),
            "sortino": round(mean / downside * math.sqrt(252) if downside > 1e-12 else 0.0, 4),
            "max_drawdown": round(max_drawdown, 8),
            "turnover": round(turnover, 8),
        },
        [round(_finite(value), 8) for value in equity],
        trades,
    )


def _coefficient_summary(values: list[float], positions: list[float]) -> dict[str, float | str]:
    latest = values[-1] if values else 0.0
    exposure = positions[-1] if positions else 0.0
    mean = sum(values) / max(len(values), 1)
    variance = sum((value - mean) ** 2 for value in values) / max(len(values), 1)
    return {
        "latest_factor_value": round(latest, 8),
        "target_exposure": round(exposure, 6),
        "mean": round(mean, 8),
        "stddev": round(math.sqrt(variance), 8),
        "positive_ratio": round(sum(1 for value in values if value > 0) / max(len(values), 1), 6),
        "direction": "LONG" if exposure > 0.05 else "SHORT" if exposure < -0.05 else "FLAT",
    }


def _time_to_epoch(value: Any) -> int:
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).replace("Z", "+00:00")
    return int(datetime.fromisoformat(text).timestamp())


class _SnapshotDataManager:
    """Minimal AlphaMaster-compatible in-memory data manager."""

    def __init__(self, bars: list[dict[str, Any]]) -> None:
        import torch
        from data_pipeline.data_manager import MT5DataManager

        self._torch = torch
        self.symbols = ["XUNTRADE"]
        self.raw_dict = {
            field: torch.tensor([[float(row[field]) for row in bars]], dtype=torch.float32)
            for field in ("open", "high", "low", "close", "volume")
        }
        self.raw_dict["time"] = torch.tensor([[_time_to_epoch(row["open_time"]) for row in bars]], dtype=torch.int64)
        self._target_ret = MT5DataManager._compute_target_ret(self.raw_dict["open"])
        self._feat_tensor = None

    @property
    def feat_tensor(self):  # type: ignore[no-untyped-def]
        from model_core.features import MT5FeatureEngineer
        if self._feat_tensor is None:
            self._feat_tensor = MT5FeatureEngineer.compute_features(self.raw_dict)
        return self._feat_tensor

    @property
    def target_ret(self):  # type: ignore[no-untyped-def]
        return self._target_ret


def _progress_payload(
    engine: Any,
    *,
    train_steps: int,
    state: str,
    phase: str,
    message: str,
) -> dict[str, Any]:
    history = {
        key: [_finite(item) for item in values]
        for key, values in engine.training_history.items()
        if isinstance(values, list) and key != "_low_entropy_streak"
    }
    current_step = len(history.get("step", []))
    return {
        "state": state,
        "phase": phase,
        "current_step": current_step,
        "train_steps": train_steps,
        "progress_pct": round(current_step / max(train_steps, 1) * 100, 2),
        "best_score": _finite(engine.best_score, -999.0),
        "best_formula": engine._decode_formula(engine.best_formula) if engine.best_formula else None,
        "history": history,
        "message": message,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }


def _candidate(engine: Any, tokens: list[int], alpha_score: float, data: _SnapshotDataManager) -> dict[str, Any] | None:
    from model_core.engine import AlphaEngine, _build_walk_forward_folds, compute_target_positions_stateless

    result = engine.vm.execute(tokens, data.feat_tensor)
    if result is None:
        return None
    values = _safe_series(result.detach().cpu().reshape(-1).tolist())
    positions = _safe_series(compute_target_positions_stateless(result).detach().cpu().reshape(-1).tolist())
    closes = _safe_series(data.raw_dict["close"].detach().cpu().reshape(-1).tolist())
    metrics, equity, trades = _metrics(positions, closes)
    ic_mean, ic_stability = AlphaEngine._compute_ic(result, data.target_ret)
    # AlphaMaster's elite-pool score is an OOS score.  Retain it explicitly
    # rather than replacing it with a display-only return metric.
    metrics.update(
        {
            "alpha_master_oos_score": round(_finite(alpha_score), 6),
            "information_coefficient": round(_finite(ic_mean.item()), 6),
            "ic_stability": round(_finite(ic_stability.item()), 6),
        }
    )
    return {
        "formula": engine._decode_formula(tokens),
        "formula_tokens": [int(token) for token in tokens],
        "family": "alphagpt_constrained_rl",
        "metrics": metrics,
        "coefficient_summary": _coefficient_summary(values, positions),
        "coefficient_series": [round(value, 8) for value in values],
        "equity_curve": equity,
        "trades": trades,
        "positions": [round(value, 8) for value in positions],
    }


def run(input_path: Path) -> None:
    payload = json.loads(input_path.read_text(encoding="utf-8"))
    workspace = input_path.parent
    progress_path = workspace / "progress.json"
    result_path = workspace / "result.json"
    root = Path(str(payload["alpha_master_root"])).resolve()
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    os.chdir(workspace)

    from model_core.config import ModelConfig
    from model_core.engine import AlphaEngine

    train_steps = int(payload["train_steps"])
    ModelConfig.TRAIN_STEPS = train_steps
    ModelConfig.BATCH_SIZE = int(payload["batch_size"])
    ModelConfig.PARALLEL_EVAL = False
    # A user-selected run keeps the reference model's constrained sampler,
    # walk-forward scoring and LoRD regularisation.  It only bounds the search
    # budget; it does not replace the AlphaMaster algorithm with a fixed rule.
    bars = list(payload["bars"])
    data = _SnapshotDataManager(bars)
    engine = AlphaEngine(
        data_manager=data,
        use_lord_regularization=True,
        n_folds=3,
        target_symbol=str(payload["run_id"]),
    )
    _write_json(
        progress_path,
        _progress_payload(
            engine,
            train_steps=train_steps,
            state="RUNNING",
            phase="FEATURE_BUILDING",
            message="AlphaGPT 已初始化；正在构建特征与受约束公式空间。",
        ),
    )

    original_save = engine._save_training_history_live

    def save_progress() -> None:
        original_save()
        _write_json(
            progress_path,
            _progress_payload(
                engine,
                train_steps=train_steps,
                state="RUNNING",
                phase="TRAINING",
                message="正在执行 AlphaGPT 采样、样本外验证和策略梯度更新。",
            ),
        )

    engine._save_training_history_live = save_progress  # type: ignore[method-assign]
    engine.train(end_step=train_steps)
    _write_json(
        progress_path,
        _progress_payload(
            engine,
            train_steps=train_steps,
            state="RUNNING",
            phase="CANDIDATE_ASSEMBLY",
            message="训练步数已完成；正在计算候选公式的系数、暴露和成本回测摘要。",
        ),
    )
    if not engine.best_formula:
        raise RuntimeError("AlphaMaster 在当前训练预算内没有通过样本外门控的有效公式；请提高训练步数或检查历史数据质量。")

    pool: list[tuple[float, int, list[int], int]] = list(engine._elite_pool)
    pool.sort(key=lambda item: item[0], reverse=True)
    formulas: list[tuple[float, list[int]]] = [(float(score), list(tokens)) for score, _, tokens, _ in pool]
    if not any(tokens == engine.best_formula for _, tokens in formulas):
        formulas.insert(0, (float(engine.best_score), list(engine.best_formula)))
    candidates: list[dict[str, Any]] = []
    seen: set[tuple[int, ...]] = set()
    for score, tokens in formulas:
        identity = tuple(tokens)
        if identity in seen:
            continue
        seen.add(identity)
        candidate = _candidate(engine, tokens, score, data)
        if candidate is not None:
            candidates.append(candidate)
        if len(candidates) >= 8:
            break
    if not candidates:
        raise RuntimeError("AlphaMaster 已完成训练，但没有可持久化的有效公式。")
    result = {
        "state": "SUCCEEDED",
        "training": _progress_payload(
            engine,
            train_steps=train_steps,
            state="SUCCEEDED",
            phase="COMPLETED",
            message="训练完成；候选公式已按 AlphaMaster 样本外分数排序。",
        ),
        "candidates": candidates,
        "completed_at": datetime.now(timezone.utc).isoformat(),
    }
    _write_json(result_path, result)
    _write_json(progress_path, result["training"])


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    args = parser.parse_args()
    input_path = Path(args.input).resolve()
    try:
        run(input_path)
    except Exception as exc:  # noqa: BLE001
        workspace = input_path.parent
        _write_json(
            workspace / "progress.json",
            {
                "state": "FAILED",
                "message": f"{type(exc).__name__}: {exc}",
                "updated_at": datetime.now(timezone.utc).isoformat(),
            },
        )
        traceback.print_exc()
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
