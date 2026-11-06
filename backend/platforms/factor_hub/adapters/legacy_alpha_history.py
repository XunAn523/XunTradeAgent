"""Read-only projections of old AlphaMaster workspaces; no worker ownership."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
import json
import math
from pathlib import Path
from typing import Any


def _finite_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value): raise ValueError('Non-finite legacy progress')
    return value


def _invalid_constant(_text: str):
    raise ValueError('Non-JSON legacy progress')


class LegacyAlphaHistory:
    def __init__(self, get_pool: Callable[[], Awaitable[Any]]) -> None:
        self._get_pool = get_pool

    async def project(self, run: dict[str, Any]) -> dict[str, Any]:
        if run.get('engine_id') != 'alpha_master_rl_v1' or run.get('state') not in {'RUNNING', 'PENDING'}:
            return run
        pool = await self._get_pool()
        reference = await pool.fetchval('select worker_ref from factor.factor_runs where factor_run_id=$1::uuid', run['run_id'])
        progress, logs = await asyncio.to_thread(self._read, Path(str(reference))) if reference else (None, [])
        result = {**run, 'legacy_runtime': {'protocol_status': 'NOT_ENABLED', 'management': 'UNMANAGED',
            'can_resume': False, 'can_cancel': False,
            'message': '历史训练仅保留记录和进度读取；当前服务不接管、恢复或停止原工作进程。'}}
        if progress is not None:
            result['training'] = {**progress, 'log_tail': logs}
            # Preserve the old visible failure projection without changing PG
            # or importing a workspace result into candidate revisions.
            if str(progress.get('state', '')).upper() == 'FAILED':
                result['state'] = 'FAILED'
        return result

    @staticmethod
    def _read(workspace: Path) -> tuple[dict[str, Any] | None, list[str]]:
        progress = None
        try:
            with (workspace / 'progress.json').open('rb') as stream:
                content = stream.read(256 * 1024 + 1)
            if len(content) <= 256 * 1024:
                value = json.loads(content.decode('utf-8'), parse_float=_finite_float, parse_constant=_invalid_constant)
                if isinstance(value, dict): progress = value
        except (OSError, ValueError, RecursionError):
            pass
        logs = []
        try:
            with (workspace / 'worker.log').open('rb') as stream:
                stream.seek(0, 2); stream.seek(max(0, stream.tell() - 64 * 1024))
                logs = stream.read(64 * 1024).decode('utf-8', errors='replace').splitlines()[-80:]
        except OSError:
            pass
        return progress, logs
