from dataclasses import replace
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService, SnapshotRequest
from platforms.data_hub.application.data_policy import resolve_profile
from platforms.data_hub.domain.data_use import DataUse, DataUseDeniedError, require_data_use
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.history_reader import HistoryRead
from platforms.factor_hub.application.postgres_research_service import PostgresResearchService
from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore


@pytest.mark.integration
async def test_snapshot_provenance_survives_restart_and_current_restrictions(fresh_database_url, tmp_path):
    pytest.importorskip("pyarrow")
    import asyncpg
    bars = AnalysisInputGateway._builtin_replay_bars("EQUITY:CN.SSE:600519", CanonicalTimeframe.D1, 60)
    bars = tuple(replace(bar, source=replace(bar.source, provider_id="eastmoney_public")) for bar in bars)
    query = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(bars=bars)))
    store = FilesystemArtifactStore(tmp_path)
    def service():
        return DatasetSnapshotService(database_url=fresh_database_url, artifact_store=store, query_bars=query, history_reader=None)
    snapshots = service()
    request = SnapshotRequest("eastmoney_public", bars[0].instrument_id, CanonicalTimeframe.D1, min_bars=40, max_bars=60)
    descriptor = await snapshots.create(request, idempotency_key="provenance-fixed-input")
    assert descriptor["provenance"]["data_use"]["allowed_uses"] == ["OBSERVE", "FACTOR", "BACKTEST"]
    assert descriptor["provenance"]["calendar"]["timezone"] == "Asia/Shanghai"
    reader = SimpleNamespace(read_closed_bars=AsyncMock(return_value=HistoryRead(bars,
        {bar.open_time.isoformat(): bar.revision for bar in bars}, {"AVAILABLE": len(bars)})))
    fact_snapshots = DatasetSnapshotService(database_url=fresh_database_url, artifact_store=store,
        query_bars=query, history_reader=reader)
    try:
        fact = await fact_snapshots.create(request, idempotency_key="provenance-fact-path")
        assert fact["snapshot_id"] == descriptor["snapshot_id"]
        with pytest.raises(ValueError, match="different snapshot request"):
            await fact_snapshots.create(replace(request, max_bars=59), idempotency_key="provenance-fact-path")
    finally:
        await fact_snapshots.close()
    await snapshots.authorize(descriptor["snapshot_id"], DataUse.BACKTEST)
    research = PostgresResearchService(query, None, database_url=fresh_database_url, artifact_store=store, snapshots=snapshots)
    preflight = await research.preflight_data(descriptor["snapshot_id"])
    assert not preflight["formal_ready"] and "VERIFIED_CALENDAR_REQUIRED" in preflight["reasons"]
    await research.close()
    snapshots = service()
    assert (await snapshots.get(descriptor["snapshot_id"]))["snapshot_hash"] == descriptor["snapshot_hash"]
    same = await snapshots.create(request, idempotency_key="provenance-fixed-input")
    assert same["snapshot_id"] == descriptor["snapshot_id"]
    connection = await asyncpg.connect(fresh_database_url)
    legacy_id = str(uuid4())
    await connection.execute("""insert into market.dataset_snapshots (
        snapshot_id,tenant_id,data_profile_id,snapshot_hash,start_at,end_at,bar_count,
        high_watermark,parquet_artifact_id,quality_report_artifact_id,state)
        select $1::uuid,tenant_id,data_profile_id,$2,start_at,end_at,bar_count,
        high_watermark,parquet_artifact_id,quality_report_artifact_id,state
        from market.dataset_snapshots where snapshot_id=$3::uuid""", legacy_id, uuid4().hex * 2, descriptor["snapshot_id"])
    assert (await snapshots.get(legacy_id))["provenance"] is None
    with pytest.raises(DataUseDeniedError, match="SNAPSHOT_PROOF_INSUFFICIENT"):
        await snapshots.authorize(legacy_id, DataUse.FACTOR)
    await connection.execute("update market.data_profiles set allow_research=false where provider_id='eastmoney_public'")
    with pytest.raises(DataUseDeniedError, match="CURRENT_PROFILE_RESTRICTED"):
        await snapshots.authorize(descriptor["snapshot_id"], DataUse.BACKTEST)
    with pytest.raises(DataUseDeniedError):
        await snapshots.create(request, idempotency_key="provenance-after-restriction")
    assert await snapshots.get(descriptor["snapshot_id"]) == same
    await snapshots.retire(descriptor["snapshot_id"], reason="test-retirement")
    assert (await snapshots.get(descriptor["snapshot_id"]))["state"] == "RETIRED"
    with pytest.raises(ValueError, match="not READY"):
        await snapshots.authorize(descriptor["snapshot_id"], DataUse.BACKTEST)
    await connection.close()
    await snapshots.close()


@pytest.mark.integration
async def test_upgrade_preserves_legacy_permissions_without_granting_unknown_uses(fresh_database_url):
    import asyncpg
    connection = await asyncpg.connect(fresh_database_url)
    try:
        await connection.execute("insert into market.provider_definitions (provider_id,source_kind,quality_tier) values ('unknown','PUBLIC','DISPLAY_ONLY')")
        await connection.execute("""insert into market.data_profiles (data_profile_id,provider_id,asset_class,profile_version,quality_tier,allow_research,allow_paper,effective_from)
            values (gen_random_uuid(),'unknown','EQUITY','old','DISPLAY_ONLY',true,true,now()),
                   (gen_random_uuid(),'eastmoney_public','EQUITY','old','DISPLAY_ONLY',false,false,now())""")
        path = Path(__file__).resolve().parents[2] / "migrations/0025_data_use_and_provenance.sql"
        await connection.execute(path.read_text(encoding="utf-8"))
        await connection.execute(path.read_text(encoding="utf-8"))
        async with connection.transaction():
            unknown = await resolve_profile(connection, "unknown", "EQUITY")
            known = await resolve_profile(connection, "eastmoney_public", "EQUITY")
        assert unknown["review_state"] == "PENDING" and unknown["allow_paper"]
        assert known["review_state"] == "APPROVED" and not known["allow_research"]
        with pytest.raises(DataUseDeniedError):
            require_data_use("unknown", DataUse.PAPER, profile=unknown)
        with pytest.raises(DataUseDeniedError):
            require_data_use("eastmoney_public", DataUse.FACTOR, profile=known)
    finally:
        await connection.close()


@pytest.mark.integration
async def test_profile_default_creation_is_concurrent_and_restrictive(fresh_database_url):
    import asyncio
    import asyncpg
    pool = await asyncpg.create_pool(fresh_database_url, min_size=1, max_size=8)
    async def resolve():
        async with pool.acquire() as connection:
            async with connection.transaction():
                return await resolve_profile(connection, "parquet_replay", "EQUITY")
    try:
        profiles = await asyncio.gather(*(resolve() for _ in range(8)))
        assert len({str(profile["data_profile_id"]) for profile in profiles}) == 1
        assert all(profile["allow_paper"] and profile["review_state"] == "APPROVED" for profile in profiles)
    finally:
        await pool.close()
