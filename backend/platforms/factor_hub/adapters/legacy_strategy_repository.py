"""SQL for historical research strategies; the application owns each unit of work."""
from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import datetime
import json
from typing import Any

from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.ports.artifact_store import StoredArtifact

_LOCAL_PRINCIPAL_ID = '00000000-0000-0000-0000-000000000002'


class LegacyStrategyRepository:
    def __init__(self, get_pool: Callable[[], Awaitable[Any]]) -> None:
        self._get_pool = get_pool

    @asynccontextmanager
    async def transaction(self):
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                yield connection

    async def create_receipt(self, connection: Any, key: str):
        return await connection.fetchval("select resource_id from core.idempotency_keys where tenant_id=$1::uuid and scope='strategy.create' and idempotency_key=$2", LOCAL_TENANT_ID, key)

    async def name_exists(self, connection: Any, name: str):
        return await connection.fetchval('select 1 from strategy.strategies where tenant_id=$1::uuid and lower(name)=lower($2)', LOCAL_TENANT_ID, name)

    async def insert_definition(self, connection: Any, strategy_id: str, name: str):
        await connection.execute("""insert into strategy.strategies(strategy_id,tenant_id,owner_principal_id,name,state,current_revision)
            values($1::uuid,$2::uuid,$3::uuid,$4,'ACTIVE',1)""", strategy_id, LOCAL_TENANT_ID, _LOCAL_PRINCIPAL_ID, name)

    async def insert_revision(self, connection: Any, *, strategy_id: str, revision: int, factor_id: str,
            factor_revision: int, entry_rules: dict, exit_rules: dict, risk: dict, data_profile_id: str,
            revision_hash: str, note: str | None = None):
        await connection.execute("""insert into strategy.strategy_revisions(strategy_id,revision,factor_id,factor_revision,
            entry_rules,exit_rules,risk_rules,revision_note,data_profile_id,state,revision_hash)
            values($1::uuid,$2,$3::uuid,$4,$5::jsonb,$6::jsonb,$7::jsonb,$8,$9::uuid,'PUBLISHED',$10)""",
            strategy_id, revision, factor_id, factor_revision, json.dumps(entry_rules), json.dumps(exit_rules),
            json.dumps(risk), note, data_profile_id, revision_hash)

    async def publish_revision(self, connection: Any, strategy_id: str, revision: int):
        await connection.execute("""insert into strategy.strategy_publications(publication_id,strategy_id,strategy_revision,
            channel,state,approved_by,approved_at) values($1::uuid,$2::uuid,$3,'RESEARCH','PUBLISHED',$4::uuid,now())
            on conflict(strategy_id,strategy_revision,channel) do update
            set state='PUBLISHED',approved_by=excluded.approved_by,approved_at=excluded.approved_at""",
            new_uuid7(), strategy_id, revision, _LOCAL_PRINCIPAL_ID)

    async def activate_revision(self, connection: Any, strategy_id: str, revision: int):
        await connection.execute("update strategy.strategies set current_revision=$1,state='ACTIVE',updated_at=now() where strategy_id=$2::uuid", revision, strategy_id)

    async def save_create_receipt(self, connection: Any, key: str, request_hash: str, strategy_id: str):
        await connection.execute("""insert into core.idempotency_keys(tenant_id,scope,idempotency_key,request_hash,resource_type,resource_id,expires_at)
            values($1::uuid,'strategy.create',$2,$3,'strategy',$4::uuid,now()+interval '7 days')""",
            LOCAL_TENANT_ID, key, request_hash, strategy_id)

    async def rows(self):
        pool = await self._get_pool()
        return await pool.fetch('select strategy_id from strategy.strategies where tenant_id=$1::uuid order by created_at desc', LOCAL_TENANT_ID)

    async def metadata(self, strategy_id: str):
        pool = await self._get_pool()
        return await pool.fetchrow("""select s.strategy_id,s.name,s.state as strategy_state,s.current_revision,s.created_at,s.updated_at,
            s.last_evaluated_at,s.last_signal_at,r.factor_id,r.factor_revision,r.entry_rules,r.exit_rules,r.risk_rules,r.revision_note,
            r.state as revision_state,fr.dataset_snapshot_id as snapshot_id,ds.snapshot_hash,dp.provider_id,dp.asset_class,
            member.instrument_id,member.timeframe from strategy.strategies s
            join strategy.strategy_revisions r on r.strategy_id=s.strategy_id and r.revision=s.current_revision
            join factor.factor_revisions fr on fr.factor_id=r.factor_id and fr.revision=r.factor_revision
            join market.dataset_snapshots ds on ds.snapshot_id=fr.dataset_snapshot_id
            join market.data_profiles dp on dp.data_profile_id=r.data_profile_id
            join market.dataset_snapshot_members member on member.snapshot_id=fr.dataset_snapshot_id
            where s.strategy_id=$1::uuid and s.tenant_id=$2::uuid order by member.timeframe asc limit 1""", strategy_id, LOCAL_TENANT_ID)

    async def recent_signals(self, strategy_id: str, revision: int):
        pool = await self._get_pool()
        return await pool.fetch("""select signal_artifact_id from strategy.strategy_signal_runs
            where strategy_id=$1::uuid and strategy_revision=$2 and state='SUCCEEDED' order by generated_at desc limit 8""", strategy_id, revision)

    async def signal_count(self, strategy_id: str, revision: int):
        pool = await self._get_pool()
        return await pool.fetchval('select count(*) from strategy.strategy_signal_runs where strategy_id=$1::uuid and strategy_revision=$2', strategy_id, revision)

    async def set_state(self, strategy_id: str, state: str):
        pool = await self._get_pool()
        return await pool.execute('update strategy.strategies set state=$1,updated_at=now() where strategy_id=$2::uuid and tenant_id=$3::uuid', state, strategy_id, LOCAL_TENANT_ID)

    async def existing_signal(self, strategy: dict, open_time: datetime, bar_revision: int):
        pool = await self._get_pool()
        return await pool.fetchval("""select signal_artifact_id from strategy.strategy_signal_runs
            where strategy_id=$1::uuid and strategy_revision=$2 and instrument_id=$3 and timeframe=$4
            and open_time=$5::timestamptz and bar_revision=$6""", strategy['strategy_id'], strategy['revision'],
            strategy['instrument_id'], strategy['timeframe'], open_time, bar_revision)

    async def mark_evaluated(self, strategy_id: str, *, connection: Any = None, new_signal: bool = False):
        executor = connection if connection is not None else await self._get_pool()
        if new_signal:
            await executor.execute('update strategy.strategies set last_evaluated_at=now(),last_signal_at=now(),updated_at=now() where strategy_id=$1::uuid', strategy_id)
        else:
            await executor.execute('update strategy.strategies set last_evaluated_at=now() where strategy_id=$1::uuid', strategy_id)

    async def insert_signal(self, connection: Any, strategy: dict, signal_id: str, open_time: datetime,
            bar_revision: int, snapshot_id: str, artifact: StoredArtifact, signal_hash: str):
        return await connection.execute("""insert into strategy.strategy_signal_runs(signal_run_id,event_id,strategy_id,
            strategy_revision,instrument_id,timeframe,open_time,bar_revision,snapshot_id,signal_artifact_id,signal_hash,state,generated_at)
            values($1::uuid,$2::uuid,$3::uuid,$4,$5,$6,$7::timestamptz,$8,$9::uuid,$10::uuid,$11,'SUCCEEDED',now())
            on conflict(strategy_id,strategy_revision,instrument_id,timeframe,open_time,bar_revision) do nothing""",
            signal_id, new_uuid7(), strategy['strategy_id'], strategy['revision'], strategy['instrument_id'],
            strategy['timeframe'], open_time, bar_revision, snapshot_id, artifact.artifact_id, signal_hash)

    async def active_rows(self):
        pool = await self._get_pool()
        rows = await pool.fetch(
            "select strategy_id from strategy.strategies where tenant_id = $1::uuid and state = 'ACTIVE' order by updated_at asc",
            LOCAL_TENANT_ID,
        )
        return rows
