"""Durable MVP factor, strategy, and backtest façade.

The deterministic formula engine remains intentionally small, but its inputs and
outputs are persisted as a dataset snapshot plus immutable artifacts.  PostgreSQL
is the lifecycle authority; no user-visible run is reconstructed from an
in-process dictionary after it has been committed.
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import os
import subprocess
import sys
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from platforms.data_hub.application.market_data_collector import MarketDataCollector
from platforms.data_hub.application.query_bars import MarketQueryService
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService, SnapshotRequest
from platforms.data_hub.domain.data_use import DataUse
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.factor_hub.application.mvp_research_service import (
    MvpResearchService,
    ResearchDataPendingError,
    ResearchEngineUnavailableError,
    replay_ohlc_backtest,
)
from platforms.factor_hub.adapters.alpha_master_runtime import alpha_master_root, profile as alpha_master_profile
from platforms.factor_hub.application.strategy_runtime import (
    default_entry_rules,
    default_exit_rules,
    normalize_risk_rules,
    positions_for_strategy,
    strategy_signal,
)
from platforms.shared.adapters.postgres.artifact_repository import PostgresArtifactRepository
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID, PostgresOutboxRepository
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.ports.artifact_store import ArtifactStore, StoredArtifact


_LOCAL_PRINCIPAL_ID = "00000000-0000-0000-0000-000000000002"
_SEARCH_PROFILE_ID = "00000000-0000-0000-0000-000000000020"
_ALPHA_SEARCH_PROFILE_ID = "00000000-0000-0000-0000-000000000021"


@dataclass(slots=True)
class _AlphaRunJob:
    run: dict[str, Any]
    workspace: Path
    process: Any
    log_tail: list[str] = field(default_factory=list)
    task: asyncio.Task[None] | None = None
    cancelled: bool = False


class PostgresResearchService:
    """Persistent implementation of the existing research API surface."""

    def __init__(
        self,
        query_bars: MarketQueryService,
        collector: MarketDataCollector,
        *,
        database_url: str,
        artifact_store: ArtifactStore,
        snapshots: DatasetSnapshotService,
    ) -> None:
        self._engine = MvpResearchService(query_bars, collector)
        self._database_url = database_url
        self._artifact_store = artifact_store
        self._snapshots = snapshots
        self._artifacts = PostgresArtifactRepository(database_url)
        self._outbox = PostgresOutboxRepository(database_url)
        self._pool: Any | None = None
        self._guard = asyncio.Lock()
        self._alpha_jobs: dict[str, _AlphaRunJob] = {}
        self._alpha_jobs_guard = asyncio.Lock()
        self._alpha_finalize_guard = asyncio.Lock()
        self._runtime_root = Path(os.getenv("ALPHA_MASTER_RUNTIME_DIR", str(Path(__file__).resolve().parents[3] / "var" / "alpha_master_runs"))).resolve()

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
        key = idempotency_key or new_uuid7()
        existing = await self._existing_factor_run(key)
        if existing is not None:
            return existing
        if engine_id not in {"deterministic_baseline_v1", "alpha_master_rl_v1"}:
            raise ResearchEngineUnavailableError(f"unknown factor engine: {engine_id}")
        if engine_id == "alpha_master_rl_v1":
            runtime = alpha_master_profile()
            if runtime.status != "READY":
                raise ResearchEngineUnavailableError(runtime.message)
            if train_steps < 24:
                raise ValueError("AlphaMaster MVP 训练至少需要 24 步，以产生可观察的真实训练进度。")
        snapshot = await self._snapshots.create(
            SnapshotRequest(
                provider_id=provider_id,
                instrument_id=instrument_id,
                timeframe=timeframe,
                min_bars=max(40, min(bar_limit, 10_000)),
                max_bars=min(max(bar_limit, 40), 10_000),
            ),
            idempotency_key=f"factor-input:{key}",
        )
        bars = await self._read_parquet_rows(snapshot["parquet_artifact_id"])
        if engine_id == "alpha_master_rl_v1":
            return await self._queue_alpha_master_run(
                provider_id=provider_id,
                instrument_id=instrument_id,
                timeframe=timeframe,
                snapshot=snapshot,
                bars=bars,
                train_steps=train_steps,
                idempotency_key=key,
            )
        result = MvpResearchService.deterministic_run_from_snapshot(
            provider_id=provider_id,
            instrument_id=instrument_id,
            timeframe=timeframe,
            snapshot_id=snapshot["snapshot_id"],
            snapshot_hash=snapshot["snapshot_hash"],
            created_at=snapshot["created_at"],
            bars=bars,
            engine_id=engine_id,
        )
        return await self._persist_factor_run(result, idempotency_key=key)

    async def preflight_data(self, snapshot_id: str, *, warmup: int = 20, horizon: int = 1, gap: int = 0) -> dict:
        from platforms.factor_hub.domain.research_input import InputProtocol, preflight
        snapshot = await self._snapshots.authorize(snapshot_id, DataUse.FACTOR)
        bars = await self._read_parquet_rows(snapshot["parquet_artifact_id"])
        calendar = snapshot["provenance"].get("calendar", {})
        pool = await self._get_pool()
        sessions = await pool.fetch("""
            select min(open_at) as open_at from market.market_calendar_sessions
            where calendar_id=$1 and calendar_version=$2 and is_trading_day=true
              and trading_date >= $3::timestamptz::date - 1 and trading_date <= $4::timestamptz::date + 1
            group by trading_date order by open_at
        """, calendar.get("market_calendar_id", "UNKNOWN"), calendar.get("version", "UNKNOWN"),
            datetime.fromisoformat(bars[0]["open_time"]), datetime.fromisoformat(bars[-1]["open_time"]))
        expected = [row["open_at"].isoformat() for row in sessions if row["open_at"] is not None
                    and datetime.fromisoformat(bars[0]["open_time"]) <= row["open_at"] <= datetime.fromisoformat(bars[-1]["open_time"])]
        report = preflight(bars, expected, InputProtocol(warmup=warmup, horizon=horizon, gap=gap))
        if any(row["timeframe"] != "1d" for row in bars):
            report["formal_ready"] = False
            report["reasons"].append("F1_DAILY_CALENDAR_REQUIRED")
        return {"snapshot_id": snapshot_id, "snapshot_hash": snapshot["snapshot_hash"], **report}

    async def _queue_alpha_master_run(
        self,
        *,
        provider_id: str,
        instrument_id: str,
        timeframe: CanonicalTimeframe,
        snapshot: dict[str, Any],
        bars: tuple[dict[str, Any], ...],
        train_steps: int,
        idempotency_key: str,
    ) -> dict[str, Any]:
        """Start AlphaMaster in a separate process over one immutable snapshot."""
        run_id = new_uuid7()
        created_at = datetime.now(timezone.utc).isoformat()
        workspace = self._runtime_root / run_id
        await asyncio.to_thread(workspace.mkdir, parents=True, exist_ok=True)
        run = {
            "run_id": run_id,
            "state": "RUNNING",
            "engine_id": "alpha_master_rl_v1",
            "provider_id": provider_id,
            "instrument_id": instrument_id,
            "timeframe": timeframe.value,
            "snapshot_id": snapshot["snapshot_id"],
            "snapshot_hash": snapshot["snapshot_hash"],
            "created_at": created_at,
            "train_steps": train_steps,
            "training": {
                "state": "QUEUED",
                "phase": "SNAPSHOT_FROZEN",
                "current_step": 0,
                "train_steps": train_steps,
                "progress_pct": 0.0,
                "history": {"step": [], "best_score": [], "val_score": []},
                "message": "已冻结数据中台快照；正在启动 AlphaMaster 独立训练工作进程。",
                "log_tail": [],
            },
            "candidates": [],
            "events": [
                {"sequence": 1, "type": "snapshot_resolved", "message": f"已冻结 {len(bars)} 根已收盘规范 K 线，用于 AlphaMaster 训练。"},
                {"sequence": 2, "type": "training_queued", "message": f"AlphaGPT 受约束强化学习已排队：{train_steps} 步、3 折滚动样本外验证。"},
            ],
        }
        initial_artifact = await self._store_json_artifact("factor_run", run_id, "result", run)
        await self._insert_alpha_run_pending(run, idempotency_key=idempotency_key, workspace=workspace, checkpoint_artifact_id=initial_artifact.artifact_id)
        worker_input = {
            "run_id": run_id,
            "alpha_master_root": str(alpha_master_root()),
            "train_steps": train_steps,
            # The reference default is intentionally expensive (192 x 9000).
            # MVP changes only this explicit per-run budget, preserving the
            # same constrained sampling, RL update and validation logic.
            "batch_size": 64,
            "bars": list(bars),
        }
        input_path = workspace / "input.json"
        await asyncio.to_thread(
            input_path.write_text,
            json.dumps(worker_input, ensure_ascii=False, default=self._json_default),
            "utf-8",
        )
        try:
            env = {**os.environ, "PYTHONUNBUFFERED": "1"}
            process = subprocess.Popen(
                [sys.executable, "-u", "-m", "platforms.factor_hub.adapters.alpha_master_worker", "--input", str(input_path)],
                cwd=str(Path(__file__).resolve().parents[3]),
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=env,
            )
        except Exception as exc:  # noqa: BLE001
            await self._mark_alpha_run_failed(run, f"无法启动 AlphaMaster 工作进程：{type(exc).__name__}: {exc}")
            return await self.get_run(run_id) or run
        job = _AlphaRunJob(run=run, workspace=workspace, process=process)
        async with self._alpha_jobs_guard:
            self._alpha_jobs[run_id] = job
        job.task = asyncio.create_task(self._monitor_alpha_worker(job), name=f"alpha-master:{run_id}")
        return run

    async def _insert_alpha_run_pending(
        self,
        run: dict[str, Any],
        *,
        idempotency_key: str,
        workspace: Path,
        checkpoint_artifact_id: str,
    ) -> None:
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                profile_id = await self._ensure_search_profile(connection, "alpha_master_rl_v1")
                await connection.execute(
                    """
                    insert into factor.factor_runs (
                        factor_run_id, tenant_id, idempotency_key, dataset_snapshot_id, search_profile_id,
                        search_profile_revision, engine_id, state, worker_ref, checkpoint_artifact_id, started_at
                    ) values ($1::uuid, $2::uuid, $3, $4::uuid, $5::uuid, 1, 'alpha_master_rl_v1',
                              'RUNNING', $6, $7::uuid, now())
                    """,
                    run["run_id"], LOCAL_TENANT_ID, idempotency_key, run["snapshot_id"], profile_id,
                    str(workspace), checkpoint_artifact_id,
                )
                for event in run["events"]:
                    await connection.execute(
                        """
                        insert into factor.factor_run_events (factor_run_id, sequence, event_id, event_type, payload)
                        values ($1::uuid, $2, $3::uuid, $4, $5::jsonb)
                        """,
                        run["run_id"], event["sequence"], new_uuid7(), event["type"], json.dumps({"message": event["message"]}),
                    )

    async def _monitor_alpha_worker(self, job: _AlphaRunJob) -> None:
        log_path = job.workspace / "worker.log"
        try:
            while True:
                line = await asyncio.to_thread(job.process.stdout.readline) if job.process.stdout else ""
                if not line:
                    break
                clean = line.rstrip()
                if clean:
                    job.log_tail.append(clean)
                    del job.log_tail[:-80]
                    await asyncio.to_thread(self._append_worker_log, log_path, clean)
            code = await asyncio.to_thread(job.process.wait)
            if job.cancelled:
                await self._mark_alpha_run_cancelled(job.run)
            elif code == 0:
                await self._finalize_alpha_run_if_ready(job.run["run_id"])
            else:
                progress = await self._read_json_file(job.workspace / "progress.json")
                message = str((progress or {}).get("message") or f"AlphaMaster 工作进程异常退出（exit={code}）。")
                await self._mark_alpha_run_failed(job.run, message)
        except asyncio.CancelledError:
            # Uvicorn reload must not kill a detached training process.  A new
            # service instance can finish the job from its workspace result.
            raise
        except Exception as exc:  # noqa: BLE001
            await self._mark_alpha_run_failed(job.run, f"训练监控失败：{type(exc).__name__}: {exc}")
        finally:
            async with self._alpha_jobs_guard:
                self._alpha_jobs.pop(job.run["run_id"], None)

    async def _finalize_alpha_run_if_ready(self, run_id: str) -> None:
        value = await self._read_json_artifact("factor_run", run_id, "result")
        if value is None or value.get("engine_id") != "alpha_master_rl_v1" or value.get("state") != "RUNNING":
            return
        workspace = await self._alpha_workspace_for(run_id)
        if workspace is None:
            return
        result = await self._read_json_file(workspace / "result.json")
        if result is None or result.get("state") != "SUCCEEDED":
            return
        async with self._alpha_finalize_guard:
            current = await self._read_json_artifact("factor_run", run_id, "result")
            if current is None or current.get("state") != "RUNNING":
                return
            await self._complete_alpha_run(current, result)

    async def _complete_alpha_run(self, run: dict[str, Any], worker_result: dict[str, Any]) -> None:
        raw_candidates: list[dict[str, Any]] = []
        for raw in worker_result.get("candidates", []):
            formula = str(raw.get("formula") or "")
            if not formula:
                continue
            raw_candidates.append({
                **raw,
                "engine_id": "alpha_master_rl_v1",
                "state": "VALIDATED",
                "snapshot_id": run["snapshot_id"],
                "snapshot_hash": run["snapshot_hash"],
            })
        candidates = await self._prepare_factor_candidates(raw_candidates)
        if not candidates:
            await self._mark_alpha_run_failed(run, "AlphaMaster 未返回可持久化候选公式。")
            return
        factor_artifacts: dict[str, StoredArtifact] = {}
        for candidate in candidates:
            factor_artifacts[candidate["factor_id"]] = await self._store_factor_result_artifact(candidate)
        completed = {
            **run,
            "state": "COMPLETED",
            "training": worker_result.get("training", run.get("training", {})),
            "candidates": candidates,
            "events": [
                *run["events"],
                {"sequence": 3, "type": "training_completed", "message": f"AlphaMaster 训练完成，已通过样本外门控并保留 {len(candidates)} 个去重候选公式。"},
            ],
        }
        run_artifact = await self._store_json_artifact("factor_run", run["run_id"], "result", completed)
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                profile_id = await self._ensure_search_profile(connection, "alpha_master_rl_v1")
                await connection.execute(
                    """
                    update factor.factor_runs
                       set state = 'SUCCEEDED', checkpoint_artifact_id = $2::uuid, finished_at = now(), error = null
                     where factor_run_id = $1::uuid and state = 'RUNNING'
                    """,
                    run["run_id"], run_artifact.artifact_id,
                )
                for candidate in candidates:
                    await self._write_factor_candidate(
                        connection, run["run_id"], run["snapshot_id"], candidate,
                        factor_artifacts[candidate["factor_id"]], profile_id=profile_id,
                    )
                await connection.execute(
                    """
                    insert into factor.factor_run_events (factor_run_id, sequence, event_id, event_type, payload)
                    values ($1::uuid, 3, $2::uuid, 'factor.run.completed', $3::jsonb)
                    on conflict (factor_run_id, sequence) do nothing
                    """,
                    run["run_id"], new_uuid7(), json.dumps({"candidate_count": len(candidates), "engine_id": "alpha_master_rl_v1"}),
                )
                event = EventEnvelope.create(
                    "factor.run.completed.v1",
                    {"factor_run_id": run["run_id"], "snapshot_id": run["snapshot_id"], "engine_id": "alpha_master_rl_v1"},
                    dedup_key=run["run_id"], tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(event, aggregate_type="factor_run", aggregate_id=run["run_id"], connection=connection)

    async def _mark_alpha_run_failed(self, run: dict[str, Any], message: str) -> None:
        failed = {
            **run,
            "state": "FAILED",
            "training": {**run.get("training", {}), "state": "FAILED", "message": message},
            "events": [*run.get("events", []), {"sequence": 3, "type": "training_failed", "message": message}],
        }
        artifact = await self._store_json_artifact("factor_run", run["run_id"], "result", failed)
        pool = await self._get_pool()
        await pool.execute(
            """
            update factor.factor_runs
               set state = 'FAILED', checkpoint_artifact_id = $2::uuid, error = $3::jsonb, finished_at = now()
             where factor_run_id = $1::uuid and state in ('PENDING', 'RUNNING')
            """,
            run["run_id"], artifact.artifact_id, json.dumps({"message": message}),
        )

    async def _mark_alpha_run_cancelled(self, run: dict[str, Any]) -> None:
        cancelled = {
            **run,
            "state": "CANCELLED",
            "training": {**run.get("training", {}), "state": "CANCELLED", "message": "已由用户停止 AlphaMaster 训练。"},
            "events": [*run.get("events", []), {"sequence": 3, "type": "training_cancelled", "message": "已由用户停止 AlphaMaster 训练。"}],
        }
        artifact = await self._store_json_artifact("factor_run", run["run_id"], "result", cancelled)
        pool = await self._get_pool()
        await pool.execute(
            """
            update factor.factor_runs
               set state = 'CANCELLED', checkpoint_artifact_id = $2::uuid, finished_at = now()
             where factor_run_id = $1::uuid and state in ('PENDING', 'RUNNING')
            """,
            run["run_id"], artifact.artifact_id,
        )

    async def _alpha_runtime_status(self, run_id: str, run: dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
        async with self._alpha_jobs_guard:
            job = self._alpha_jobs.get(run_id)
        workspace = job.workspace if job is not None else await self._alpha_workspace_for(run_id)
        if workspace is None:
            return None, []
        progress = await self._read_json_file(workspace / "progress.json")
        if job is not None:
            return progress, list(job.log_tail)
        log_tail = await asyncio.to_thread(self._tail_worker_log, workspace / "worker.log")
        return progress, log_tail

    async def _alpha_workspace_for(self, run_id: str) -> Path | None:
        pool = await self._get_pool()
        value = await pool.fetchval("select worker_ref from factor.factor_runs where factor_run_id = $1::uuid", run_id)
        return Path(str(value)) if value else None

    @staticmethod
    def _append_worker_log(path: Path, line: str) -> None:
        with path.open("a", encoding="utf-8") as handle:
            handle.write(f"{line}\n")

    @staticmethod
    def _tail_worker_log(path: Path, limit: int = 80) -> list[str]:
        if not path.exists():
            return []
        return path.read_text(encoding="utf-8", errors="replace").splitlines()[-limit:]

    @staticmethod
    async def _read_json_file(path: Path) -> dict[str, Any] | None:
        def read() -> dict[str, Any] | None:
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
                return raw if isinstance(raw, dict) else None
            except (FileNotFoundError, json.JSONDecodeError, OSError):
                return None
        return await asyncio.to_thread(read)

    @staticmethod
    def _json_default(value: Any) -> str:
        if isinstance(value, (datetime,)):
            return value.isoformat()
        return str(value)

    async def list_runs(self) -> list[dict[str, Any]]:
        pool = await self._get_pool()
        rows = await pool.fetch(
            """
            select run.factor_run_id
              from factor.factor_runs run
             where run.tenant_id = $1::uuid
             order by run.created_at desc
            """,
            LOCAL_TENANT_ID,
        )
        return [value for row in rows if (value := await self.get_run(str(row["factor_run_id"]))) is not None]

    async def get_active_factor_run(self) -> dict[str, Any] | None:
        """Return the newest unfinished run without loading historical candidates.

        The browser uses this small recovery projection after a route refresh so
        that a durable AlphaMaster worker remains visible while it is running.
        """
        pool = await self._get_pool()
        value = await pool.fetchval(
            """
            select factor_run_id
              from factor.factor_runs
             where tenant_id = $1::uuid and state in ('PENDING', 'RUNNING')
             order by created_at desc
             limit 1
            """,
            LOCAL_TENANT_ID,
        )
        return await self.get_run(str(value)) if value is not None else None

    async def get_run(self, run_id: str) -> dict[str, Any] | None:
        await self._finalize_alpha_run_if_ready(run_id)
        value = await self._read_json_artifact("factor_run", run_id, "result")
        if value is None or value.get("engine_id") != "alpha_master_rl_v1":
            return value
        if value.get("state") != "RUNNING":
            return value
        progress, log_tail = await self._alpha_runtime_status(run_id, value)
        if progress is not None:
            value["training"] = {**progress, "log_tail": log_tail}
            state = str(progress.get("state", "")).upper()
            if state == "RUNNING":
                value["state"] = "RUNNING"
            elif state == "FAILED":
                value["state"] = "FAILED"
        return value

    async def cancel_factor_run(self, run_id: str) -> dict[str, Any] | None:
        """Stop an active AlphaMaster worker without touching completed research."""
        async with self._alpha_jobs_guard:
            job = self._alpha_jobs.get(run_id)
        if job is None:
            return await self.get_run(run_id)
        if job.process.poll() is None:
            job.cancelled = True
            job.process.terminate()
        return {**job.run, "state": "CANCELLING", "training": {**job.run.get("training", {}), "state": "CANCELLING", "message": "正在请求停止 AlphaMaster 训练工作进程。"}}

    async def list_factors(self) -> list[dict[str, Any]]:
        pool = await self._get_pool()
        rows = await pool.fetch(
            """
            select definition.factor_id, revision.revision, revision.state
             from factor.factor_definitions definition
              join factor.factor_revisions revision on revision.factor_id = definition.factor_id
             where definition.tenant_id = $1::uuid
               and revision.state <> 'REVOKED'
               and revision.revision = (
                    select max(latest.revision)
                      from factor.factor_revisions latest
                     where latest.factor_id = definition.factor_id
               )
             order by definition.created_at desc
            """,
            LOCAL_TENANT_ID,
        )
        values: list[dict[str, Any]] = []
        for row in rows:
            try:
                factor = await self._read_factor_revision_artifact(str(row["factor_id"]), int(row["revision"]))
            except Exception:  # noqa: BLE001
                # Historical artifacts may reside in an optional object store
                # that is temporarily offline.  Do not make a failed history
                # card block engine discovery or a new factor training run.
                continue
            if factor is not None:
                factor["revision"] = row["revision"]
                factor["state"] = row["state"]
                values.append(factor)
        return values

    async def publish_factor(self, factor_id: str) -> dict[str, Any] | None:
        pool = await self._get_pool()
        engine=await pool.fetchval("select engine_id from factor.factor_definitions where factor_id=$1::uuid and tenant_id=$2::uuid",factor_id,LOCAL_TENANT_ID)
        if engine is None:
            return None
        if engine!="legacy":
            from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
            raise MiningConflict("F1 publication requires an explicit revision and independent validation report")
        snapshot_id = await pool.fetchval("select dataset_snapshot_id from factor.factor_revisions where factor_id=$1::uuid order by revision desc limit 1", factor_id)
        if snapshot_id is not None:
            await self._snapshots.authorize(str(snapshot_id), DataUse.FACTOR)
        factor_revision: int | None = None
        async with pool.acquire() as connection:
            async with connection.transaction():
                factor_revision = await connection.fetchval(
                    "select max(revision) from factor.factor_revisions where factor_id = $1::uuid",
                    factor_id,
                )
                if factor_revision is None:
                    return None
                result = await connection.execute(
                    """
                    update factor.factor_revisions
                       set state = 'PUBLISHED', published_at = now()
                     where factor_id = $1::uuid and revision = $2 and state in ('VALIDATED', 'PUBLISHED')
                    """,
                    factor_id, factor_revision,
                )
                if result == "UPDATE 0":
                    return None
                await connection.execute(
                    """
                    insert into factor.factor_publications (
                        publication_id, factor_id, factor_revision, channel, state, approved_by, approved_at
                    ) values ($1::uuid, $2::uuid, $3, 'RESEARCH', 'PUBLISHED', $4::uuid, now())
                    on conflict (factor_id, factor_revision, channel) do update
                        set state = 'PUBLISHED', approved_at = now()
                    """,
                    new_uuid7(),
                    factor_id,
                    factor_revision,
                    _LOCAL_PRINCIPAL_ID,
                )
                event = EventEnvelope.create(
                    "factor.revision.published.v1",
                    {"factor_id": factor_id, "revision": factor_revision},
                    dedup_key=f"{factor_id}:{factor_revision}:research",
                    tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(
                    event, aggregate_type="factor", aggregate_id=factor_id, connection=connection
                )
        factor = await self._read_factor_revision_artifact(factor_id, int(factor_revision))
        if factor is not None:
            factor["state"] = "PUBLISHED"
        return factor

    async def delete_factor(self, factor_id: str) -> dict[str, Any] | None:
        """Hide a factor and revoke it while keeping immutable research evidence."""
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                engine = await connection.fetchval(
                    """
                    select engine_id from factor.factor_definitions
                     where factor_id = $1::uuid and tenant_id = $2::uuid
                    """,
                    factor_id, LOCAL_TENANT_ID,
                )
                if engine is None:
                    return None
                if engine!="legacy":
                    from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
                    raise MiningConflict("F1 revocation requires an explicit revision and reference checks")
                references = await connection.fetchval(
                    """
                    select count(*)
                      from strategy.strategy_revisions revision
                      join strategy.strategies strategy on strategy.strategy_id = revision.strategy_id
                     where revision.factor_id = $1::uuid and strategy.tenant_id = $2::uuid
                    """,
                    factor_id, LOCAL_TENANT_ID,
                )
                if int(references or 0) > 0:
                    raise ValueError(
                        f"该因子已被 {references} 个策略版本引用，不能删除；请先为相关策略选择替代因子。"
                    )
                await connection.execute(
                    """
                    update factor.factor_revisions
                       set state = 'REVOKED', revoked_at = coalesce(revoked_at, now())
                     where factor_id = $1::uuid and state <> 'REVOKED'
                    """,
                    factor_id,
                )
                await connection.execute(
                    """
                    update factor.factor_publications
                       set state = 'REVOKED', reason = coalesce(reason, 'deleted from research catalog')
                     where factor_id = $1::uuid and state <> 'REVOKED'
                    """,
                    factor_id,
                )
                event = EventEnvelope.create(
                    "factor.revision.revoked.v1",
                    {"factor_id": factor_id, "reason": "deleted_from_research_catalog"},
                    dedup_key=f"{factor_id}:deleted",
                    tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(
                    event, aggregate_type="factor", aggregate_id=factor_id, connection=connection
                )
        return {"factor_id": factor_id, "state": "REVOKED"}

    async def _legacy_create_strategy(self, factor_id: str, name: str) -> dict[str, Any]:
        factor = await self._read_json_artifact("factor", factor_id, "result")
        if factor is None or not await self._factor_is_published(factor_id, int(factor.get("revision", 1))):
            raise ValueError("策略只能引用已发布的因子版本")
        strategy_id = new_uuid7()
        strategy = {
            "strategy_id": strategy_id,
            "revision": 1,
            "name": name.strip() or f"{factor['formula']} 策略",
            "state": "ACTIVE",
            "factor_id": factor_id,
            "snapshot_id": factor["snapshot_id"],
            "created_at": datetime.now(timezone.utc).isoformat(),
            "last_signal": self._signal_for_factor(factor),
        }
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                profile_id = await connection.fetchval(
                    "select data_profile_id from market.dataset_snapshots where snapshot_id = $1::uuid",
                    factor["snapshot_id"],
                )
                await connection.execute(
                    """
                    insert into strategy.strategies (
                        strategy_id, tenant_id, owner_principal_id, name, state, current_revision
                    ) values ($1::uuid, $2::uuid, $3::uuid, $4, 'ACTIVE', 1)
                    """,
                    strategy_id,
                    LOCAL_TENANT_ID,
                    _LOCAL_PRINCIPAL_ID,
                    strategy["name"],
                )
                revision_hash = self._hash_json(strategy)
                await connection.execute(
                    """
                    insert into strategy.strategy_revisions (
                        strategy_id, revision, factor_id, factor_revision, entry_rules, exit_rules,
                        data_profile_id, state, revision_hash
                    ) values ($1::uuid, 1, $2::uuid, 1, $3::jsonb, $4::jsonb, $5::uuid, 'PUBLISHED', $6)
                    """,
                    strategy_id,
                    factor_id,
                    json.dumps({"signal": "factor_target_exposure"}),
                    json.dumps({"signal": "factor_target_exposure_cross_zero"}),
                    profile_id,
                    revision_hash,
                )
                event = EventEnvelope.create(
                    "strategy.revision.published.v1",
                    {"strategy_id": strategy_id, "revision": 1},
                    dedup_key=f"{strategy_id}:1",
                    tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(
                    event, aggregate_type="strategy", aggregate_id=strategy_id, connection=connection
                )
        await self._store_json_artifact("strategy", strategy_id, "result", strategy)
        return strategy

    async def _legacy_list_strategies(self) -> list[dict[str, Any]]:
        pool = await self._get_pool()
        rows = await pool.fetch(
            "select strategy_id from strategy.strategies where tenant_id = $1::uuid order by created_at desc",
            LOCAL_TENANT_ID,
        )
        return [
            value
            for row in rows
            if (value := await self._read_json_artifact("strategy", str(row["strategy_id"]), "result")) is not None
        ]

    async def create_strategy(
        self,
        factor_id: str,
        name: str,
        risk_rules: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        clean_name = name.strip()
        factor = await self._read_json_artifact("factor", factor_id, "result")
        if factor is None or not await self._factor_is_published(factor_id, int(factor.get("revision", 1))):
            raise ValueError("strategy requires a published factor revision")
        clean_name = clean_name or f"{factor['formula']} strategy"
        context = await self._strategy_market_context(factor_id, int(factor.get("revision", 1)))
        key = idempotency_key or new_uuid7()
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                previous = await connection.fetchval(
                    "select resource_id from core.idempotency_keys where tenant_id = $1::uuid and scope = 'strategy.create' and idempotency_key = $2",
                    LOCAL_TENANT_ID, key,
                )
                if previous is not None:
                    existing = await self.get_strategy(str(previous))
                    if existing is not None:
                        return existing
                conflict = await connection.fetchval(
                    "select 1 from strategy.strategies where tenant_id = $1::uuid and lower(name) = lower($2)",
                    LOCAL_TENANT_ID, clean_name,
                )
                if conflict:
                    raise ValueError("strategy name already exists")
                strategy_id = new_uuid7()
                entry_rules, exit_rules, normalized_risk = default_entry_rules(), default_exit_rules(), normalize_risk_rules(risk_rules)
                await connection.execute(
                    """
                    insert into strategy.strategies (
                        strategy_id, tenant_id, owner_principal_id, name, state, current_revision
                    ) values ($1::uuid, $2::uuid, $3::uuid, $4, 'ACTIVE', 1)
                    """,
                    strategy_id, LOCAL_TENANT_ID, _LOCAL_PRINCIPAL_ID, clean_name,
                )
                revision_hash = self._hash_json({
                    "strategy_id": strategy_id, "revision": 1, "factor_id": factor_id,
                    "entry_rules": entry_rules, "exit_rules": exit_rules, "risk_rules": normalized_risk,
                })
                await connection.execute(
                    """
                    insert into strategy.strategy_revisions (
                        strategy_id, revision, factor_id, factor_revision, entry_rules, exit_rules,
                        risk_rules, data_profile_id, state, revision_hash
                    ) values ($1::uuid, 1, $2::uuid, $3, $4::jsonb, $5::jsonb, $6::jsonb, $7::uuid, 'PUBLISHED', $8)
                    """,
                    strategy_id, factor_id, context["factor_revision"], json.dumps(entry_rules), json.dumps(exit_rules),
                    json.dumps(normalized_risk), context["data_profile_id"], revision_hash,
                )
                await connection.execute(
                    """
                    insert into strategy.strategy_publications (
                        publication_id, strategy_id, strategy_revision, channel, state, approved_by, approved_at
                    ) values ($1::uuid, $2::uuid, 1, 'RESEARCH', 'PUBLISHED', $3::uuid, now())
                    on conflict (strategy_id, strategy_revision, channel) do update
                        set state = 'PUBLISHED', approved_by = excluded.approved_by, approved_at = excluded.approved_at
                    """,
                    new_uuid7(), strategy_id, _LOCAL_PRINCIPAL_ID,
                )
                event = EventEnvelope.create(
                    "strategy.revision.published.v1", {"strategy_id": strategy_id, "revision": 1},
                    dedup_key=f"{strategy_id}:1", tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(event, aggregate_type="strategy", aggregate_id=strategy_id, connection=connection)
                await connection.execute(
                    """
                    insert into core.idempotency_keys (
                        tenant_id, scope, idempotency_key, request_hash, resource_type, resource_id, expires_at
                    ) values ($1::uuid, 'strategy.create', $2, $3, 'strategy', $4::uuid, now() + interval '7 days')
                    """,
                    LOCAL_TENANT_ID, key,
                    hashlib.sha256(f"{factor_id}:{clean_name}:{json.dumps(normalized_risk, sort_keys=True)}".encode()).hexdigest(),
                    strategy_id,
                )
        await self._store_json_artifact("strategy", strategy_id, "definition", {
            "strategy_id": strategy_id, "revision": 1, "name": clean_name, "factor_id": factor_id,
            "entry_rules": entry_rules, "exit_rules": exit_rules, "risk_rules": normalized_risk,
            "deployment_channel": "RESEARCH", "created_at": datetime.now(timezone.utc).isoformat(),
        })
        try:
            return await self.evaluate_strategy(strategy_id)
        except ResearchDataPendingError:
            # Registration and publication are durable even when the next
            # closed-bar snapshot is still being collected.
            return (await self.get_strategy(strategy_id)) or {"strategy_id": strategy_id, "state": "ACTIVE"}

    async def list_strategies(self) -> list[dict[str, Any]]:
        pool = await self._get_pool()
        rows = await pool.fetch(
            "select strategy_id from strategy.strategies where tenant_id = $1::uuid order by created_at desc",
            LOCAL_TENANT_ID,
        )
        return [value for row in rows if (value := await self.get_strategy(str(row["strategy_id"]))) is not None]

    async def get_strategy(self, strategy_id: str) -> dict[str, Any] | None:
        pool = await self._get_pool()
        row = await pool.fetchrow(
            """
            select s.strategy_id, s.name, s.state as strategy_state, s.current_revision, s.created_at, s.updated_at,
                   s.last_evaluated_at, s.last_signal_at, r.factor_id, r.factor_revision, r.entry_rules, r.exit_rules,
                   r.risk_rules, r.revision_note, r.state as revision_state, fr.dataset_snapshot_id as snapshot_id,
                   ds.snapshot_hash, dp.provider_id, dp.asset_class, member.instrument_id, member.timeframe
              from strategy.strategies s
              join strategy.strategy_revisions r on r.strategy_id = s.strategy_id and r.revision = s.current_revision
              join factor.factor_revisions fr on fr.factor_id = r.factor_id and fr.revision = r.factor_revision
              join market.dataset_snapshots ds on ds.snapshot_id = fr.dataset_snapshot_id
              join market.data_profiles dp on dp.data_profile_id = r.data_profile_id
              join market.dataset_snapshot_members member on member.snapshot_id = fr.dataset_snapshot_id
             where s.strategy_id = $1::uuid and s.tenant_id = $2::uuid
             order by member.timeframe asc
             limit 1
            """,
            strategy_id, LOCAL_TENANT_ID,
        )
        if row is None:
            return None
        recent_rows = await pool.fetch(
            """
            select signal_artifact_id from strategy.strategy_signal_runs
             where strategy_id = $1::uuid and strategy_revision = $2 and state = 'SUCCEEDED'
             order by generated_at desc limit 8
            """,
            strategy_id, row["current_revision"],
        )
        signals: list[dict[str, Any]] = []
        for signal_row in recent_rows:
            artifact_id = signal_row["signal_artifact_id"]
            if artifact_id is None:
                continue
            artifact = await self._artifacts.find(str(artifact_id))
            if artifact is not None:
                signals.append(json.loads((await self._artifact_store.open_verified(artifact)).decode("utf-8")))
        return {
            "strategy_id": str(row["strategy_id"]), "revision": row["current_revision"], "name": row["name"],
            "state": row["strategy_state"], "revision_state": row["revision_state"], "deployment_channel": "RESEARCH",
            "factor_id": str(row["factor_id"]), "factor_revision": row["factor_revision"], "snapshot_id": str(row["snapshot_id"]),
            "snapshot_hash": row["snapshot_hash"], "provider_id": row["provider_id"], "asset_class": row["asset_class"],
            "instrument_id": row["instrument_id"], "timeframe": row["timeframe"],
            "entry_rules": self._json_object(row["entry_rules"]),
            "exit_rules": self._json_object(row["exit_rules"]),
            "risk_rules": normalize_risk_rules(self._json_object(row["risk_rules"])),
            "revision_note": row["revision_note"],
            "created_at": row["created_at"].isoformat(), "updated_at": row["updated_at"].isoformat(),
            "last_evaluated_at": row["last_evaluated_at"].isoformat() if row["last_evaluated_at"] else None,
            "last_signal_at": row["last_signal_at"].isoformat() if row["last_signal_at"] else None,
            "last_signal": signals[0] if signals else None, "signal_count": await pool.fetchval(
                "select count(*) from strategy.strategy_signal_runs where strategy_id = $1::uuid and strategy_revision = $2",
                strategy_id, row["current_revision"],
            ), "recent_signals": signals,
        }

    async def set_strategy_state(self, strategy_id: str, state: str) -> dict[str, Any]:
        if state not in {"ACTIVE", "PAUSED", "ARCHIVED"}:
            raise ValueError("strategy state must be ACTIVE, PAUSED or ARCHIVED")
        pool = await self._get_pool()
        result = await pool.execute(
            "update strategy.strategies set state = $1, updated_at = now() where strategy_id = $2::uuid and tenant_id = $3::uuid",
            state, strategy_id, LOCAL_TENANT_ID,
        )
        if result == "UPDATE 0":
            raise ValueError("strategy was not found")
        value = await self.get_strategy(strategy_id)
        if value is None:
            raise ValueError("strategy was not found")
        return value

    async def create_strategy_revision(
        self, strategy_id: str, factor_id: str, risk_rules: dict[str, Any] | None, note: str | None = None,
    ) -> dict[str, Any]:
        strategy = await self.get_strategy(strategy_id)
        factor = await self._read_json_artifact("factor", factor_id, "result")
        if strategy is None:
            raise ValueError("strategy was not found")
        if factor is None or not await self._factor_is_published(factor_id, int(factor.get("revision", 1))):
            raise ValueError("strategy revision requires a published factor")
        context = await self._strategy_market_context(factor_id, int(factor.get("revision", 1)))
        risk = normalize_risk_rules(risk_rules)
        revision = int(strategy["revision"]) + 1
        entry_rules, exit_rules = default_entry_rules(), default_exit_rules()
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                revision_hash = self._hash_json({"strategy_id": strategy_id, "revision": revision, "factor_id": factor_id, "risk_rules": risk})
                await connection.execute(
                    """
                    insert into strategy.strategy_revisions (
                        strategy_id, revision, factor_id, factor_revision, entry_rules, exit_rules,
                        risk_rules, revision_note, data_profile_id, state, revision_hash
                    ) values ($1::uuid, $2, $3::uuid, $4, $5::jsonb, $6::jsonb, $7::jsonb, $8, $9::uuid, 'PUBLISHED', $10)
                    """,
                    strategy_id, revision, factor_id, context["factor_revision"], json.dumps(entry_rules), json.dumps(exit_rules),
                    json.dumps(risk), (note or "").strip() or None, context["data_profile_id"], revision_hash,
                )
                await connection.execute(
                    """
                    insert into strategy.strategy_publications (
                        publication_id, strategy_id, strategy_revision, channel, state, approved_by, approved_at
                    ) values ($1::uuid, $2::uuid, $3, 'RESEARCH', 'PUBLISHED', $4::uuid, now())
                    on conflict (strategy_id, strategy_revision, channel) do update
                        set state = 'PUBLISHED', approved_by = excluded.approved_by, approved_at = excluded.approved_at
                    """,
                    new_uuid7(), strategy_id, revision, _LOCAL_PRINCIPAL_ID,
                )
                await connection.execute(
                    "update strategy.strategies set current_revision = $1, state = 'ACTIVE', updated_at = now() where strategy_id = $2::uuid",
                    revision, strategy_id,
                )
                event = EventEnvelope.create(
                    "strategy.revision.published.v1", {"strategy_id": strategy_id, "revision": revision},
                    dedup_key=f"{strategy_id}:{revision}", tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(event, aggregate_type="strategy", aggregate_id=strategy_id, connection=connection)
        try:
            return await self.evaluate_strategy(strategy_id)
        except ResearchDataPendingError:
            return (await self.get_strategy(strategy_id)) or {"strategy_id": strategy_id, "state": "ACTIVE"}

    async def evaluate_strategy(self, strategy_id: str) -> dict[str, Any]:
        strategy = await self.get_strategy(strategy_id)
        if strategy is None:
            raise ValueError("strategy was not found")
        if strategy["state"] != "ACTIVE":
            return strategy
        snapshot = await self._snapshots.create(
            SnapshotRequest(
                provider_id=strategy["provider_id"], instrument_id=strategy["instrument_id"],
                timeframe=CanonicalTimeframe(strategy["timeframe"]), min_bars=40, max_bars=500,
            ), idempotency_key=f"strategy-evaluate:{strategy_id}:{strategy['revision']}:{new_uuid7()}",
        )
        bars = await self._read_parquet_rows(snapshot["parquet_artifact_id"])
        factor = await self._read_json_artifact("factor", strategy["factor_id"], "result")
        if factor is None:
            raise ValueError("strategy factor artifact is unavailable")
        calculated = MvpResearchService.deterministic_run_from_snapshot(
            provider_id=strategy["provider_id"], instrument_id=strategy["instrument_id"],
            timeframe=CanonicalTimeframe(strategy["timeframe"]), snapshot_id=snapshot["snapshot_id"],
            snapshot_hash=snapshot["snapshot_hash"], created_at=snapshot["created_at"], bars=bars,
        )
        candidate = next((item for item in calculated["candidates"] if item["formula"] == factor["formula"]), None)
        if candidate is None:
            raise ValueError("strategy factor formula is unavailable in the deterministic runtime")
        positions = positions_for_strategy(candidate["positions"], strategy["entry_rules"], strategy["exit_rules"], strategy["risk_rules"])
        latest_bar = bars[-1]
        signal = strategy_signal(
            strategy_id=strategy_id, strategy_revision=int(strategy["revision"]), factor_id=strategy["factor_id"],
            provider_id=strategy["provider_id"], instrument_id=strategy["instrument_id"], asset_class=strategy["asset_class"],
            timeframe=strategy["timeframe"], snapshot_id=snapshot["snapshot_id"], snapshot_hash=snapshot["snapshot_hash"],
            open_time=str(latest_bar["open_time"]), bar_revision=int(latest_bar["revision"]), target_exposure=positions[-1],
            risk_rules=strategy["risk_rules"],
        )
        signal["signal_id"] = new_uuid7()
        signal_hash = self._hash_json(signal)
        pool = await self._get_pool()
        existing = await pool.fetchval(
            """
            select signal_artifact_id from strategy.strategy_signal_runs
             where strategy_id = $1::uuid and strategy_revision = $2 and instrument_id = $3 and timeframe = $4
               and open_time = $5::timestamptz and bar_revision = $6
            """,
            strategy_id, strategy["revision"], strategy["instrument_id"], strategy["timeframe"], latest_bar["open_time"], latest_bar["revision"],
        )
        if existing is not None:
            await pool.execute("update strategy.strategies set last_evaluated_at = now() where strategy_id = $1::uuid", strategy_id)
            return (await self.get_strategy(strategy_id)) or strategy
        artifact = await self._store_json_artifact("strategy_signal", signal["signal_id"], "signal", signal)
        async with pool.acquire() as connection:
            async with connection.transaction():
                inserted = await connection.execute(
                    """
                    insert into strategy.strategy_signal_runs (
                        signal_run_id, event_id, strategy_id, strategy_revision, instrument_id, timeframe, open_time,
                        bar_revision, snapshot_id, signal_artifact_id, signal_hash, state, generated_at
                    ) values ($1::uuid, $2::uuid, $3::uuid, $4, $5, $6, $7::timestamptz, $8, $9::uuid, $10::uuid, $11, 'SUCCEEDED', now())
                    on conflict (strategy_id, strategy_revision, instrument_id, timeframe, open_time, bar_revision) do nothing
                    """,
                    signal["signal_id"], new_uuid7(), strategy_id, strategy["revision"], strategy["instrument_id"],
                    strategy["timeframe"], latest_bar["open_time"], latest_bar["revision"], snapshot["snapshot_id"],
                    artifact.artifact_id, signal_hash,
                )
                if inserted == "INSERT 0 1":
                    await connection.execute(
                        "update strategy.strategies set last_evaluated_at = now(), last_signal_at = now(), updated_at = now() where strategy_id = $1::uuid",
                        strategy_id,
                    )
                    event = EventEnvelope.create(
                        "strategy.signal.created.v1", {"strategy_id": strategy_id, "signal_id": signal["signal_id"], "snapshot_id": snapshot["snapshot_id"]},
                        dedup_key=signal_hash, tenant_id=LOCAL_TENANT_ID,
                    )
                    await self._outbox.append(event, aggregate_type="strategy_signal", aggregate_id=signal["signal_id"], connection=connection)
                else:
                    await connection.execute(
                        "update strategy.strategies set last_evaluated_at = now() where strategy_id = $1::uuid",
                        strategy_id,
                    )
        return (await self.get_strategy(strategy_id)) or strategy

    async def evaluate_active_strategies(self) -> list[dict[str, Any]]:
        pool = await self._get_pool()
        rows = await pool.fetch(
            "select strategy_id from strategy.strategies where tenant_id = $1::uuid and state = 'ACTIVE' order by updated_at asc",
            LOCAL_TENANT_ID,
        )
        results: list[dict[str, Any]] = []
        for row in rows:
            try:
                results.append(await self.evaluate_strategy(str(row["strategy_id"])))
            except (ResearchDataPendingError, ValueError):
                value = await self.get_strategy(str(row["strategy_id"]))
                if value is not None:
                    results.append(value)
        return results

    async def create_backtest(
        self, mode: str, resource_id: str, initial_cash: float, initial_position: float
    ) -> dict[str, Any]:
        strategy: dict[str, Any] | None = None
        if mode == "strategy":
            strategy = await self.get_strategy(resource_id)
            factor_id = strategy["factor_id"] if strategy else None
        else:
            factor_id = resource_id
        factor = await self._read_json_artifact("factor", factor_id, "result") if factor_id else None
        if factor is None:
            raise ValueError("未找到可回测的因子或策略版本")
        await self._snapshots.authorize(factor["snapshot_id"], DataUse.BACKTEST)
        strategy_positions = positions_for_strategy(
            list(factor["positions"]), strategy["entry_rules"], strategy["exit_rules"], strategy["risk_rules"],
        ) if strategy else None
        replay = await self._replay_backtest(factor, initial_cash, initial_position, strategy_positions)
        backtest_run_id = new_uuid7()
        result = {
            "run_id": backtest_run_id,
            "mode": mode,
            "resource_id": resource_id,
            "state": "COMPLETED",
            "factor_id": factor_id,
            "strategy_revision": strategy["revision"] if strategy else None,
            "snapshot_id": factor["snapshot_id"],
            "snapshot_hash": factor["snapshot_hash"],
            "initial_cash": initial_cash,
            "initial_position": initial_position,
            **replay,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "fill_policy": "next_open_target_exposure_v1",
            "execution_assumptions": {
                "signal_timing": "factor value from bar t executes at open of bar t+1",
                "fees": "none",
                "slippage": "none",
                "lot_policy": "fractional quantity for MVP",
                "short_policy": "synthetic unmargined short exposure for MVP",
            },
        }
        pool = await self._get_pool()
        report = await self._store_json_artifact("backtest_run", backtest_run_id, "result", result)
        async with pool.acquire() as connection:
            async with connection.transaction():
                profile_id = await self._ensure_backtest_profile(connection)
                await connection.execute(
                    """
                    insert into backtest.backtest_runs (
                        backtest_run_id, tenant_id, idempotency_key, resource_type, resource_id, resource_revision,
                        dataset_snapshot_id, backtest_profile_id, backtest_profile_revision, engine_id, state,
                        summary_metrics, started_at, finished_at
                    ) values ($1::uuid, $2::uuid, $3, $4, $5::uuid, $6, $7::uuid, $8::uuid, 1,
                              'deterministic_ohlc_v2', 'SUCCEEDED', $9::jsonb, now(), now())
                    """,
                    backtest_run_id,
                    LOCAL_TENANT_ID,
                    backtest_run_id,
                    "STRATEGY" if mode == "strategy" else "FACTOR",
                    resource_id,
                    strategy["revision"] if strategy else 1,
                    factor["snapshot_id"],
                    profile_id,
                    json.dumps(result["metrics"]),
                )
                await connection.execute(
                    """
                    insert into backtest.backtest_run_events (backtest_run_id, sequence, event_id, event_type, payload)
                    values ($1::uuid, 1, $2::uuid, 'backtest.completed', $3::jsonb)
                    """,
                    backtest_run_id,
                    new_uuid7(),
                    json.dumps({"summary_metrics": result["metrics"]}),
                )
                await connection.execute(
                    """
                    insert into backtest.backtest_reports (
                        report_id, backtest_run_id, summary_metrics, report_artifact_id, content_sha256
                    ) values ($1::uuid, $2::uuid, $3::jsonb, $4::uuid, $5)
                    """,
                    new_uuid7(),
                    backtest_run_id,
                    json.dumps(result["metrics"]),
                    report.artifact_id,
                    report.sha256,
                )
                event = EventEnvelope.create(
                    "backtest.run.completed.v1",
                    {"backtest_run_id": backtest_run_id},
                    dedup_key=backtest_run_id,
                    tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(
                    event, aggregate_type="backtest_run", aggregate_id=backtest_run_id, connection=connection
                )
        return result

    async def get_backtest(self, run_id: str) -> dict[str, Any] | None:
        return await self._read_json_artifact("backtest_run", run_id, "result")

    async def overview(self) -> dict[str, Any]:
        pool = await self._get_pool()
        counts = await pool.fetchrow(
            """
            select
                (select count(*) from factor.factor_runs where tenant_id = $1::uuid) as factor_runs,
                (select count(*) from factor.factor_definitions where tenant_id = $1::uuid) as factors,
                (select count(*) from factor.factor_revisions revision join factor.factor_definitions definition
                    on definition.factor_id = revision.factor_id
                  where definition.tenant_id = $1::uuid and revision.state = 'PUBLISHED') as published_factors,
                (select count(*) from strategy.strategies where tenant_id = $1::uuid) as strategies,
                (select count(*) from backtest.backtest_runs where tenant_id = $1::uuid) as backtests
            """,
            LOCAL_TENANT_ID,
        )
        return {**dict(counts), "updated_at": datetime.now(timezone.utc).isoformat()}

    @staticmethod
    def capabilities() -> dict[str, Any]:
        return MvpResearchService.capabilities()

    @staticmethod
    def engine_catalog() -> list[dict[str, object]]:
        return MvpResearchService.engine_catalog()

    async def close(self) -> None:
        # Do not terminate independent AlphaMaster workers during a development
        # reload.  Stop only this process's log monitors; a new API instance
        # finalises the persisted workspace result on the next status request.
        async with self._alpha_jobs_guard:
            tasks = [job.task for job in self._alpha_jobs.values() if job.task is not None]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self._snapshots.close()
        await self._artifacts.close()
        await self._outbox.close()
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def _persist_factor_run(self, value: dict[str, Any], *, idempotency_key: str) -> dict[str, Any]:
        snapshot_id = value["snapshot_id"]
        run_output = dict(value)
        candidates = await self._prepare_factor_candidates(value["candidates"])
        factor_artifacts: dict[str, StoredArtifact] = {}
        for candidate in candidates:
            factor_artifacts[candidate["factor_id"]] = await self._store_factor_result_artifact(candidate)
        run_output["candidates"] = candidates
        await self._store_json_artifact("factor_run", value["run_id"], "result", run_output)
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                profile_id = await self._ensure_search_profile(connection, value.get("engine_id", "deterministic_baseline_v1"))
                await connection.execute(
                    """
                    insert into factor.factor_runs (
                        factor_run_id, tenant_id, idempotency_key, dataset_snapshot_id, search_profile_id,
                        search_profile_revision, engine_id, state, started_at, finished_at
                    ) values ($1::uuid, $2::uuid, $3, $4::uuid, $5::uuid, 1, $6, 'SUCCEEDED', now(), now())
                    """,
                    value["run_id"], LOCAL_TENANT_ID, idempotency_key, snapshot_id,
                    profile_id, value.get("engine_id", "deterministic_baseline_v1"),
                )
                for candidate in candidates:
                    await self._write_factor_candidate(
                        connection, value["run_id"], snapshot_id, candidate, factor_artifacts[candidate["factor_id"]],
                        profile_id=profile_id,
                    )
                await connection.execute(
                    """
                    insert into factor.factor_run_events (factor_run_id, sequence, event_id, event_type, payload)
                    values ($1::uuid, 1, $2::uuid, 'factor.run.completed', $3::jsonb)
                    """,
                    value["run_id"], new_uuid7(), json.dumps({"candidate_count": len(candidates)}),
                )
                event = EventEnvelope.create(
                    "factor.run.completed.v1",
                    {"factor_run_id": value["run_id"], "snapshot_id": snapshot_id},
                    dedup_key=value["run_id"],
                    tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(
                    event, aggregate_type="factor_run", aggregate_id=value["run_id"], connection=connection
                )
        return run_output

    async def _write_factor_candidate(
        self,
        connection: Any,
        run_id: str,
        snapshot_id: str,
        candidate: dict[str, Any],
        artifact: StoredArtifact,
        *,
        profile_id: str,
    ) -> None:
        formula_tokens = candidate.get("formula_tokens") or [candidate["formula"]]
        formula_hash = self._formula_hash(formula_tokens)
        await connection.execute(
            """
            insert into factor.factor_definitions (
                factor_id, tenant_id, canonical_name, formula_hash, formula_tokens, formula_text, family, created_from_run_id
            ) values ($1::uuid, $2::uuid, $3, $4, $5::jsonb, $6, $7, $8::uuid)
            on conflict (tenant_id, formula_hash) do nothing
            """,
            candidate["factor_id"], LOCAL_TENANT_ID, candidate["formula"],
            formula_hash,
            json.dumps(formula_tokens), candidate["formula"], candidate["family"], run_id,
        )
        canonical_factor_id = await connection.fetchval(
            """
            select factor_id from factor.factor_definitions
             where tenant_id = $1::uuid and formula_hash = $2
            """,
            LOCAL_TENANT_ID, formula_hash,
        )
        if str(canonical_factor_id) != candidate["factor_id"]:
            raise ValueError("factor identity changed while persisting a factor run; retry the run")
        revision = int(candidate["revision"])
        metrics = {**candidate["metrics"], "result_artifact_id": artifact.artifact_id}
        await connection.execute(
            """
            insert into factor.factor_revisions (
                factor_id, revision, dataset_snapshot_id, search_profile_id, search_profile_revision,
                state, formula_tokens, metrics, validation_state
            ) values ($1::uuid, $2, $3::uuid, $4::uuid, 1, 'VALIDATED', $5::jsonb, $6::jsonb, 'PASSED')
            """,
            candidate["factor_id"], revision, snapshot_id, profile_id,
            json.dumps(formula_tokens), json.dumps(metrics),
        )
        await connection.execute(
            """
            insert into factor.factor_validation_reports (
                validation_id, factor_id, factor_revision, dataset_snapshot_id, validator_engine,
                metrics, passed, report_artifact_id, report_hash
            ) values ($1::uuid, $2::uuid, $3, $4::uuid, $5, $6::jsonb, true, $7::uuid, $8)
            on conflict do nothing
            """,
            new_uuid7(), candidate["factor_id"], revision, snapshot_id,
            f"{candidate.get('engine_id', 'deterministic_baseline_v1')}_validation_v1",
            json.dumps(candidate["metrics"]), artifact.artifact_id, artifact.sha256,
        )
        for name, raw in candidate["coefficient_summary"].items():
            if isinstance(raw, (int, float)):
                await connection.execute(
                    """
                    insert into factor.factor_coefficients (
                        factor_id, factor_revision, coefficient_name, effective_from, coefficient_value, source_run_id
                    ) values ($1::uuid, $2, $3, now(), $4, $5::uuid)
                    on conflict do nothing
                    """,
                    candidate["factor_id"], revision, name, raw, run_id,
                )

    async def _prepare_factor_candidates(self, raw_candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Resolve each formula to one durable definition and its next revision.

        The formula identity is stable across snapshots.  A new training run is
        therefore a new *revision*, not a duplicate factor definition.  This
        prevents the ``tenant_id + formula_hash`` uniqueness rule from turning
        a valid repeatable search into a 500 response.
        """
        pool = await self._get_pool()
        prepared: list[dict[str, Any]] = []
        seen_hashes: set[str] = set()
        async with pool.acquire() as connection:
            for raw in raw_candidates:
                formula_tokens = raw.get("formula_tokens") or [raw["formula"]]
                formula_hash = self._formula_hash(formula_tokens)
                if formula_hash in seen_hashes:
                    continue
                seen_hashes.add(formula_hash)
                row = await connection.fetchrow(
                    """
                    select definition.factor_id, coalesce(max(revision.revision), 0) as latest_revision
                      from factor.factor_definitions definition
                 left join factor.factor_revisions revision on revision.factor_id = definition.factor_id
                     where definition.tenant_id = $1::uuid and definition.formula_hash = $2
                  group by definition.factor_id
                    """,
                    LOCAL_TENANT_ID, formula_hash,
                )
                factor_id = str(row["factor_id"]) if row is not None else str(
                    uuid.uuid5(uuid.NAMESPACE_URL, f"factor:{formula_hash}")
                )
                revision = int(row["latest_revision"] or 0) + 1 if row is not None else 1
                prepared.append({
                    **raw,
                    "factor_id": factor_id,
                    "revision": revision,
                    "formula_tokens": formula_tokens,
                })
        return prepared

    @staticmethod
    def _formula_hash(formula_tokens: list[Any]) -> str:
        return hashlib.sha256(json.dumps(formula_tokens, sort_keys=True).encode()).hexdigest()

    async def _store_factor_result_artifact(self, candidate: dict[str, Any]) -> StoredArtifact:
        """Store an immutable revision artifact and keep the factor link at latest."""
        artifact = await self._store_json_artifact("factor", candidate["factor_id"], "result", candidate)
        await self._link_artifact(
            "factor_revision", f"{candidate['factor_id']}:{candidate['revision']}", "result", artifact.artifact_id
        )
        return artifact

    async def _strategy_market_context(self, factor_id: str, factor_revision: int) -> dict[str, Any]:
        pool = await self._get_pool()
        row = await pool.fetchrow(
            """
            select fr.revision as factor_revision, fr.dataset_snapshot_id as snapshot_id, dp.data_profile_id,
                   dp.provider_id, dp.asset_class, member.instrument_id, member.timeframe
              from factor.factor_revisions fr
              join market.dataset_snapshots ds on ds.snapshot_id = fr.dataset_snapshot_id and ds.state = 'READY'
              join market.data_profiles dp on dp.data_profile_id = ds.data_profile_id
              join market.dataset_snapshot_members member on member.snapshot_id = ds.snapshot_id
             where fr.factor_id = $1::uuid and fr.revision = $2
             order by member.timeframe asc limit 1
            """,
            factor_id, factor_revision,
        )
        if row is None:
            raise ValueError("factor revision does not have a READY market snapshot")
        await self._snapshots.authorize(str(row["snapshot_id"]), DataUse.FACTOR)
        return {key: str(row[key]) if key in {"snapshot_id", "data_profile_id"} else row[key] for key in row.keys()}

    async def _ensure_search_profile(self, connection: Any, engine_id: str = "deterministic_baseline_v1") -> str:
        if engine_id == "alpha_master_rl_v1":
            feature_hash = hashlib.sha256(b"alpha-master-features-authorised-runtime-v1").hexdigest()
            operator_hash = hashlib.sha256(b"alpha-master-stackvm-operators-authorised-runtime-v1").hexdigest()
            await connection.execute(
                """
                insert into factor.feature_registry_versions (registry_id, version, features_json, source_ref, compatibility_hash)
                values ('alpha_master_features', 'v1', $1::jsonb, 'AlphaMaster/model_core/features.py', $2)
                on conflict do nothing
                """,
                json.dumps({"registry": "AlphaMaster", "feature_count": 65, "execution": "authorised_runtime"}), feature_hash,
            )
            await connection.execute(
                """
                insert into factor.operator_registry_versions (
                    registry_id, version, operators_json, max_stack_depth, compatibility_hash
                ) values ('alpha_master_stackvm', 'v1', $1::jsonb, 8, $2)
                on conflict do nothing
                """,
                json.dumps({"registry": "AlphaMaster StackVM", "execution": "constrained_rpn"}), operator_hash,
            )
            await connection.execute(
                """
                insert into factor.search_profiles (
                    search_profile_id, revision, tenant_id, engine_id,
                    feature_registry_id, feature_registry_version, operator_registry_id, operator_registry_version,
                    hyperparameters, cost_model, walk_forward_config, profile_hash
                ) values ($1::uuid, 1, $2::uuid, 'alpha_master_rl_v1',
                          'alpha_master_features', 'v1', 'alpha_master_stackvm', 'v1',
                          $3::jsonb, $4::jsonb, $5::jsonb, $6)
                on conflict do nothing
                """,
                _ALPHA_SEARCH_PROFILE_ID, LOCAL_TENANT_ID,
                json.dumps({"algorithm": "AlphaGPT constrained RL", "batch_size": 64, "formula_max_length": 8}),
                json.dumps({"position_mapping": "tanh(factor)", "source": "AlphaMaster MT5Backtest"}),
                json.dumps({"folds": 3, "selection": "out_of_sample", "de_correlation": True}),
                hashlib.sha256(b"alpha-master-rl-search-profile-v1").hexdigest(),
            )
            return _ALPHA_SEARCH_PROFILE_ID
        feature_hash = hashlib.sha256(b"deterministic-features-v1").hexdigest()
        operator_hash = hashlib.sha256(b"deterministic-operators-v1").hexdigest()
        await connection.execute(
            """
            insert into factor.feature_registry_versions (registry_id, version, features_json, source_ref, compatibility_hash)
            values ('deterministic_features', 'v1', $1::jsonb, 'builtin', $2)
            on conflict do nothing
            """,
            json.dumps(["CLOSE", "EMA_6", "EMA_20", "MOMENTUM_5"]), feature_hash,
        )
        await connection.execute(
            """
            insert into factor.operator_registry_versions (
                registry_id, version, operators_json, max_stack_depth, compatibility_hash
            ) values ('deterministic_operators', 'v1', $1::jsonb, 8, $2)
            on conflict do nothing
            """,
            json.dumps(["EMA_SPREAD", "MOMENTUM", "NEG_DEVIATION"]), operator_hash,
        )
        await connection.execute(
            """
            insert into factor.search_profiles (
                search_profile_id, revision, tenant_id, engine_id,
                feature_registry_id, feature_registry_version, operator_registry_id, operator_registry_version,
                hyperparameters, cost_model, walk_forward_config, profile_hash
            ) values ($1::uuid, 1, $2::uuid, 'deterministic_baseline_v1',
                      'deterministic_features', 'v1', 'deterministic_operators', 'v1',
                      '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, $3)
            on conflict do nothing
            """,
            _SEARCH_PROFILE_ID, LOCAL_TENANT_ID,
            hashlib.sha256(b"deterministic-search-profile-v1").hexdigest(),
        )
        return _SEARCH_PROFILE_ID

    async def _ensure_backtest_profile(self, connection: Any) -> str:
        profile_id = "00000000-0000-0000-0000-000000000022"
        await connection.execute(
            """
            insert into backtest.backtest_profiles (
                backtest_profile_id, revision, tenant_id, fill_policy, fee_model, slippage_model,
                calendar_policy, profile_hash
            ) values ($1::uuid, 1, $2::uuid, $3::jsonb, '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, $4)
            on conflict do nothing
            """,
            profile_id, LOCAL_TENANT_ID,
            json.dumps({"id": "next_open_target_exposure_v1", "signal_timing": "next_open"}),
            hashlib.sha256(b"next_open_target_exposure_v1").hexdigest(),
        )
        return profile_id

    async def _store_parquet_artifact(
        self, aggregate_type: str, aggregate_id: str, role: str, rows: tuple[dict[str, Any], ...]
    ) -> StoredArtifact:
        import pyarrow as pa
        import pyarrow.parquet as pq

        buffer = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(list(rows)), buffer, compression="zstd")
        return await self._store_artifact(aggregate_type, aggregate_id, role, buffer.getvalue(), "application/x-parquet")

    async def _store_json_artifact(
        self, aggregate_type: str, aggregate_id: str, role: str, payload: dict[str, Any]
    ) -> StoredArtifact:
        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return await self._store_artifact(aggregate_type, aggregate_id, role, raw, "application/json")

    async def _store_artifact(
        self, aggregate_type: str, aggregate_id: str, role: str, content: bytes, content_type: str
    ) -> StoredArtifact:
        artifact = await self._artifact_store.put_immutable(
            content,
            tenant_id=LOCAL_TENANT_ID,
            artifact_id=new_uuid7(),
            kind=f"{aggregate_type}.{role}",
            content_type=content_type,
            retention_class="research-audit",
        )
        artifact = await self._artifacts.register(
            artifact,
            metadata={"aggregate_type": aggregate_type, "aggregate_id": aggregate_id, "role": role},
        )
        await self._link_artifact(aggregate_type, aggregate_id, role, artifact.artifact_id)
        return artifact

    async def _link_artifact(self, aggregate_type: str, aggregate_id: str, role: str, artifact_id: str) -> None:
        pool = await self._get_pool()
        await pool.execute(
            """
            insert into core.artifact_links (tenant_id, aggregate_type, aggregate_id, role, artifact_id)
            values ($1::uuid, $2, $3, $4, $5::uuid)
            on conflict (tenant_id, aggregate_type, aggregate_id, role) do update
                set artifact_id = excluded.artifact_id, created_at = now()
            """,
            LOCAL_TENANT_ID, aggregate_type, aggregate_id, role, artifact_id,
        )

    async def _read_json_artifact(
        self, aggregate_type: str, aggregate_id: str | None, role: str
    ) -> dict[str, Any] | None:
        if not aggregate_id:
            return None
        pool = await self._get_pool()
        artifact_id = await pool.fetchval(
            """
            select artifact_id from core.artifact_links
             where tenant_id = $1::uuid and aggregate_type = $2 and aggregate_id = $3 and role = $4
            """,
            LOCAL_TENANT_ID, aggregate_type, aggregate_id, role,
        )
        if artifact_id is None:
            return None
        artifact = await self._artifacts.find(str(artifact_id))
        if artifact is None:
            return None
        return json.loads((await self._artifact_store.open_verified(artifact)).decode("utf-8"))

    async def _read_factor_revision_artifact(self, factor_id: str, revision: int) -> dict[str, Any] | None:
        value = await self._read_json_artifact("factor_revision", f"{factor_id}:{revision}", "result")
        return value if value is not None else await self._read_json_artifact("factor", factor_id, "result")

    async def _read_parquet_rows(self, artifact_id: str) -> tuple[dict[str, Any], ...]:
        """Read only an artifact registered in PG and verified by its SHA-256."""
        import pyarrow.parquet as pq

        artifact = await self._artifacts.find(artifact_id)
        if artifact is None:
            raise ValueError("dataset snapshot Parquet artifact is unavailable")
        raw = await self._artifact_store.open_verified(artifact)
        rows = tuple(pq.read_table(io.BytesIO(raw)).to_pylist())
        if not rows:
            raise ValueError("dataset snapshot contains no bars")
        return rows

    async def _replay_backtest(
        self,
        factor: dict[str, Any],
        initial_cash: float,
        initial_position: float,
        positions: list[float] | None = None,
    ) -> dict[str, Any]:
        pool = await self._get_pool()
        artifact_id = await pool.fetchval(
            "select parquet_artifact_id from market.dataset_snapshots where snapshot_id = $1::uuid and state = 'READY'",
            factor["snapshot_id"],
        )
        if artifact_id is None:
            raise ValueError("backtest requires a READY dataset snapshot")
        bars = await self._read_parquet_rows(str(artifact_id))
        return replay_ohlc_backtest(
            bars=bars,
            positions=positions if positions is not None else list(factor["positions"]),
            initial_cash=initial_cash,
            initial_position=initial_position,
        )

    async def _existing_factor_run(self, idempotency_key: str) -> dict[str, Any] | None:
        pool = await self._get_pool()
        run_id = await pool.fetchval(
            """
            select factor_run_id from factor.factor_runs
             where tenant_id = $1::uuid and idempotency_key = $2
            """,
            LOCAL_TENANT_ID,
            idempotency_key,
        )
        return await self.get_run(str(run_id)) if run_id is not None else None

    async def _factor_is_published(self, factor_id: str, revision: int | None = None) -> bool:
        pool = await self._get_pool()
        state = await pool.fetchval(
            """
            select state from factor.factor_revisions
             where factor_id = $1::uuid
               and revision = coalesce($2, (select max(latest.revision) from factor.factor_revisions latest where latest.factor_id = $1::uuid))
            """,
            factor_id, revision,
        )
        return state == "PUBLISHED"

    async def _get_pool(self) -> Any:
        if self._pool is not None:
            return self._pool
        async with self._guard:
            if self._pool is None:
                import asyncpg

                self._pool = await asyncpg.create_pool(self._database_url, min_size=1, max_size=4)
        return self._pool

    @staticmethod
    def _hash_json(value: dict[str, Any]) -> str:
        return hashlib.sha256(json.dumps(value, sort_keys=True).encode("utf-8")).hexdigest()

    @staticmethod
    def _json_object(value: Any) -> dict[str, Any]:
        """Accept asyncpg JSONB strings as well as already-decoded mappings."""
        decoded = json.loads(value) if isinstance(value, str) else value
        if not isinstance(decoded, dict):
            raise ValueError("strategy rule payload must be a JSON object")
        return dict(decoded)

    @staticmethod
    def _signal_for_factor(factor: dict[str, Any]) -> dict[str, Any]:
        exposure = float(factor["positions"][-1]) if "positions" in factor else float(factor["coefficient_summary"]["target_exposure"])
        return {
            "direction": "LONG" if exposure > 0.05 else "SHORT" if exposure < -0.05 else "FLAT",
            "target_exposure": round(exposure, 4),
            "factor_id": factor["factor_id"],
            "revision": factor["revision"],
            "snapshot_id": factor["snapshot_id"],
        }


__all__ = ["PostgresResearchService", "ResearchDataPendingError", "ResearchEngineUnavailableError"]
