"""Durable, revision-specific research evaluations over authorized snapshots."""
from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone
import hashlib
import json

from platforms.data_hub.domain.data_use import DataUse
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7
from platforms.strategy_hub.domain.evaluator import evaluate_definition, EVALUATOR_VERSION
from platforms.shared.adapters.indicator_cache import configured_indicator_cache
from platforms.strategy_hub.domain.expressions import IR_VERSION
from platforms.strategy_hub.domain.factor_references import factor_references


def digest(value: dict) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


class UserStrategyRuntimeService:
    def __init__(self, *, database_url: str, authoring, snapshots, factor_library=None):
        self._database_url = database_url
        self._authoring = authoring
        self._snapshots = snapshots
        self._factor_library=factor_library
        self._pool = None
        self._guard = asyncio.Lock()

    async def _get_pool(self):
        if self._pool is None:
            async with self._guard:
                if self._pool is None:
                    import asyncpg
                    self._pool = await asyncpg.create_pool(self._database_url, min_size=1, max_size=3)
        return self._pool

    async def close(self):
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def evaluate(self, strategy_id: str, revision: int, *, snapshot_id: str,
                       as_of: datetime | None, position: dict, idempotency_key: str) -> dict:
        strategy = await self._authoring.get(strategy_id)
        if strategy is None:
            raise ValueError("strategy was not found")
        published = next((item for item in strategy["revisions"] if item["revision"] == revision), None)
        if published is None or published["state"] != "PUBLISHED":
            raise ValueError("strategy revision was not found")
        if published["compiler_version"] not in {"python_strategy.v1", "python_strategy.v2", "python_strategy.v3"}:
            raise ValueError("unsupported strategy compiler version")
        snapshot, rows = await self._snapshots.read_rows(snapshot_id, DataUse.FACTOR)
        definition = published["canonical_definition"]
        if definition.get("runtime_contract", {}).get("expression_version", IR_VERSION) not in {"strategy-expression-v1",IR_VERSION}:
            raise ValueError("unsupported strategy expression IR version")
        scope = definition["scope"]
        proof = snapshot["provenance"]
        if scope["data_profile_id"] != proof["data_use"]["data_profile_id"]:
            raise ValueError("strategy data_profile_id does not match the frozen snapshot")
        if any(row["instrument_id"] not in scope["instrument_ids"] or row["timeframe"] != scope["timeframe"] for row in rows):
            raise ValueError("strategy instrument or timeframe does not match the snapshot")
        if scope["asset_class"] != proof["asset_class"]:
            raise ValueError("strategy asset class does not match the snapshot")
        if as_of is not None and as_of.tzinfo is None:
            raise ValueError("as_of must include timezone")
        at = (as_of or datetime.fromisoformat(rows[-1]["close_time"])).astimezone(timezone.utc)
        history = tuple(row for row in rows if row["is_closed"] and datetime.fromisoformat(row["close_time"]) <= at)
        if not history:
            raise ValueError("no closed bar is available at the decision time")
        position_at = datetime.fromisoformat(position["as_of"]) if position.get("as_of") else at
        if position_at.tzinfo is None or position_at > at:
            raise ValueError("position context cannot come from after the decision time")
        references=factor_references(definition) if published["compiler_version"]=="python_strategy.v3" else {}
        frozen=definition.get("runtime_contract",{}).get("factor_references",{})
        if set(references)!=set(frozen):
            raise ValueError("published factor references are missing their immutable evidence")
        factors={}
        for alias,reference in references.items():
            if self._factor_library is None:
                raise ValueError("factor evaluation requires the persistent research library")
            evaluation=await self._factor_library.evaluate(reference["factor_id"],reference["revision"],snapshot_id=snapshot_id,as_of=at)
            if evaluation["reference"]!=frozen[alias] or evaluation["open_times"]!=[bar["open_time"] for bar in history]:
                raise ValueError("factor evaluation differs from its published proof or decision history")
            factors[alias]=evaluation["values"]
        input_ = {"strategy_id": strategy_id, "revision": revision, "revision_hash": published["revision_hash"],
            "snapshot_id": snapshot_id, "snapshot_hash": snapshot["snapshot_hash"], "as_of": at.isoformat(),
            "position": position, "evaluator_version": EVALUATOR_VERSION, "channel": "RESEARCH","factor_references":frozen}
        input_hash = digest(input_)
        pool = await self._get_pool()
        previous = await pool.fetchrow("""select request_hash,resource_id from core.idempotency_keys
            where tenant_id=$1::uuid and scope='strategy.evaluate.v1' and idempotency_key=$2""", LOCAL_TENANT_ID, idempotency_key)
        if previous is not None:
            if previous["request_hash"] != input_hash:
                raise ValueError("Idempotency-Key was already used for a different evaluation")
            return await self.get(str(previous["resource_id"]))
        try:
            result = await asyncio.to_thread(evaluate_definition, definition, history,
                quantity=position["quantity"], cash=position["cash"],factor_values=factors,vector_store=configured_indicator_cache(history))
            if position.get("pending_orders"):
                result = {**result, "state": "UNAVAILABLE", "reason": "PENDING_ORDERS_REQUIRE_RECONCILIATION",
                          "target_exposure": None, "stop_loss_price": None, "take_profit_price": None,
                          "limit_price": None, "action": "WAIT_FOR_RECONCILIATION"}
        except ValueError as exc:
            result = {"state": "FAILED", "reason": "COMPILE_REJECTED", "message": str(exc),
                      "target_exposure": None, "stop_loss_price": None, "take_profit_price": None}
        result.update({"schema_version": "user_strategy.research_signal.v1", "channel": "RESEARCH",
            "strategy_id": strategy_id, "strategy_revision": revision, "compiler_version": published["compiler_version"],
            "revision_hash": published["revision_hash"], "snapshot_id": snapshot_id, "snapshot_hash": snapshot["snapshot_hash"],
            "data_use": proof["data_use"], "decision_bar": {key: history[-1][key] for key in ("instrument_id", "timeframe", "open_time", "close_time", "revision", "source")},
            "input_hash": input_hash,"factor_references":frozen,
            "factor_context":{alias:values[-1] for alias,values in factors.items()}})
        result["result_hash"] = digest(result)
        async with pool.acquire() as connection:
            async with connection.transaction():
                # Concurrent repeats share one business result and one receipt.
                await connection.execute("select pg_advisory_xact_lock(hashtextextended($1,0))", "strategy-evaluation:" + idempotency_key)
                prior = await connection.fetchrow("""select request_hash,resource_id from core.idempotency_keys
                    where tenant_id=$1::uuid and scope='strategy.evaluate.v1' and idempotency_key=$2""", LOCAL_TENANT_ID, idempotency_key)
                if prior is not None and prior["request_hash"] != input_hash:
                    raise ValueError("Idempotency-Key was already used for a different evaluation")
                row = await connection.fetchrow("""insert into strategy.user_strategy_evaluation_runs (
                    run_id,tenant_id,strategy_id,strategy_revision,dataset_snapshot_id,input_hash,input_json,result_json,state)
                    values ($1::uuid,$2::uuid,$3::uuid,$4,$5::uuid,$6,$7::jsonb,$8::jsonb,$9)
                    on conflict (tenant_id,input_hash) do update set input_hash=excluded.input_hash returning run_id""",
                    new_uuid7(), LOCAL_TENANT_ID, strategy_id, revision, snapshot_id, input_hash,
                    json.dumps(input_), json.dumps(result), result["state"])
                await connection.execute("""insert into core.idempotency_keys (
                    tenant_id,scope,idempotency_key,request_hash,resource_type,resource_id,expires_at)
                    values ($1::uuid,'strategy.evaluate.v1',$2,$3,'user_strategy_evaluation',$4,now()+interval '7 days')
                    on conflict (tenant_id,scope,idempotency_key) do nothing""", LOCAL_TENANT_ID, idempotency_key, input_hash, str(row["run_id"]))
                if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
                    from platforms.shared.adapters.analytics import AnalyticsStore
                    await AnalyticsStore.enqueue_ref(connection,'signal',str(row['run_id']),{'source':'user','input_hash':input_hash})
        return await self.get(str(row["run_id"]))

    async def get(self, run_id: str) -> dict | None:
        pool = await self._get_pool()
        row = await pool.fetchrow("""select run_id,input_json,result_json,created_at from strategy.user_strategy_evaluation_runs
            where run_id=$1::uuid and tenant_id=$2::uuid""", run_id, LOCAL_TENANT_ID)
        if row is None:
            return None
        def decode(value):
            return json.loads(value) if isinstance(value, str) else value
        return {"run_id": str(row["run_id"]), "input": decode(row["input_json"]),
                "result": decode(row["result_json"]), "created_at": row["created_at"].isoformat()}
