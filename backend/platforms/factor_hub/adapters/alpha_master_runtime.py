"""Optional bridge to an authorised AlphaMaster checkout.

The AlphaMaster project is kept outside this repository.  This module never
adds its source tree to the normal application import path; it only reports
whether a separately installed, authorised checkout can be used.  That keeps
the Data Hub's canonical OHLCV contract as the only input boundary.

AlphaMaster is AGPL-3.0 in its upstream repository.  Deployments must retain
the upstream notices and use the author's separate permission where applicable.
"""
from __future__ import annotations

import importlib.util
import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class AlphaMasterRuntimeProfile:
    engine_id: str
    display_name: str
    status: str
    capabilities: tuple[str, ...]
    requirements: tuple[str, ...]
    message: str

    def to_dict(self) -> dict[str, object]:
        return {
            "engine_id": self.engine_id,
            "display_name": self.display_name,
            "status": self.status,
            "capabilities": list(self.capabilities),
            "requirements": list(self.requirements),
            "message": self.message,
        }


def alpha_master_root() -> Path:
    """Return the configured checkout, with a local development fallback."""
    configured = os.getenv("XUNTRADEAGENT_ALPHAMASTER_ROOT", "").strip()
    if configured:
        return Path(configured).expanduser().resolve()
    # D:\荨安\XunTardeAgent\参考\AlphaMaster when running this workspace.
    return Path(__file__).resolve().parents[5] / "参考" / "AlphaMaster"


def profile() -> AlphaMasterRuntimeProfile:
    """Describe integration readiness without importing optional heavy modules."""
    root = alpha_master_root()
    requirements = (
        "authorised AlphaMaster checkout (XUNTRADEAGENT_ALPHAMASTER_ROOT)",
        "torch>=2.0",
        "pyarrow>=14 for Parquet historical archives",
        "at least 3000 closed canonical bars from an archive-capable provider",
    )
    capabilities = (
        "65-feature registry and StackVM formula execution",
        "AlphaGPT constrained reinforcement-learning factor discovery",
        "walk-forward / out-of-sample scoring and factor de-correlation",
        "tanh coefficient-to-target-exposure mapping",
        "cost-aware backtest and closed-bar signal replay",
    )
    if not root.exists() or not (root / "model_core" / "engine.py").exists():
        return AlphaMasterRuntimeProfile(
            "alpha_master_rl_v1",
            "AlphaMaster · 强化学习因子引擎",
            "UNAVAILABLE",
            capabilities,
            requirements,
            "未找到已授权的 AlphaMaster 检出目录；请配置 XUNTRADEAGENT_ALPHAMASTER_ROOT。",
        )
    missing = [name for name in ("torch", "pyarrow") if importlib.util.find_spec(name) is None]
    if missing:
        return AlphaMasterRuntimeProfile(
            "alpha_master_rl_v1",
            "AlphaMaster · 强化学习因子引擎",
            "UNAVAILABLE",
            capabilities,
            requirements,
            f"运行时缺少可选依赖：{', '.join(missing)}。当前仍可使用确定性基线。",
        )
    return AlphaMasterRuntimeProfile(
        "alpha_master_rl_v1",
        "AlphaMaster · 强化学习因子引擎",
        "READY",
        capabilities,
        requirements,
        "运行时依赖已就绪。启动时将从数据中台冻结不少于 3000 根已收盘 K 线，并在独立工作进程中执行受约束强化学习搜索。",
    )
