from pathlib import Path
import os
import re
from urllib.parse import urlparse, urlunparse
from uuid import uuid4

import pytest
import pytest_asyncio


@pytest_asyncio.fixture
async def fresh_database_url(request):
    url = os.getenv("XUNTRADE_TEST_DATABASE_URL", "")
    if not url:
        pytest.skip("Set an isolated XUNTRADE_TEST_DATABASE_URL")
    parsed = urlparse(url)
    from scripts.runtime_isolation import deny_validation_endpoint
    deny_validation_endpoint(url)  # Before opening admin or CREATE DATABASE.
    assert parsed.hostname in {"localhost", "127.0.0.1"} and parsed.path.startswith("/xuntradeagent_test_")
    import asyncpg
    name = "xuntradeagent_test_" + uuid4().hex
    admin = await asyncpg.connect(url)
    await admin.execute(f'create database "{name}"')
    target = urlunparse(parsed._replace(path="/" + name))
    try:
        connection = await asyncpg.connect(target)
        try:
            migrations = Path(__file__).resolve().parents[2] / "migrations"
            migration_limit=getattr(request,'param',None)
            assert migration_limit is None or migration_limit in {'0024','0032','0034','0036','0037'}
            for path in sorted(migrations.glob("*.sql")):
                if migration_limit is not None and path.name[:4]>migration_limit:
                    continue
                await connection.execute(path.read_text(encoding="utf-8"))
        finally:
            await connection.close()
        yield target
    finally:
        assert re.fullmatch(r"xuntradeagent_test_[0-9a-f]{32}", name)
        await admin.execute(f'drop database "{name}" with (force)')
        await admin.close()


@pytest_asyncio.fixture
async def market_snapshot(fresh_database_url,tmp_path):
    pytest.importorskip("pyarrow")
    from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway
    from platforms.data_hub.application.snapshot_service import DatasetSnapshotService,SnapshotRequest
    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
    from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    bars=AnalysisInputGateway._builtin_replay_bars("EQUITY:CN.SSE:600519",CanonicalTimeframe.D1,60)
    service=DatasetSnapshotService(database_url=fresh_database_url,artifact_store=FilesystemArtifactStore(tmp_path/"snapshot"),
        query_bars=SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(bars=bars))),history_reader=None)
    try:
        return await service.create(SnapshotRequest("parquet_replay",bars[0].instrument_id,CanonicalTimeframe.D1,min_bars=40,max_bars=60),idempotency_key="isolated-market-fixture")
    finally:
        await service.close()


@pytest_asyncio.fixture
async def paper_market(fresh_database_url):
    """Small explicitly registered test calendar, without snapshot side effects."""
    import asyncpg
    from dataclasses import replace
    from datetime import timedelta
    from decimal import Decimal
    from types import SimpleNamespace
    from tests.market_consumer_support import bar
    current=bar()
    previous=replace(current,open_time=current.open_time-timedelta(days=2),close_time=current.close_time-timedelta(days=2),
        open=Decimal('10'),high=Decimal('10.1'),low=Decimal('9.9'),close=Decimal('10'))
    following=replace(current,open_time=current.open_time+timedelta(days=1),close_time=current.close_time+timedelta(days=1),
        open=Decimal('9.5'),high=Decimal('10'),low=Decimal('9.46'),close=Decimal('9.6'))
    connection=await asyncpg.connect(fresh_database_url)
    try:
        await connection.execute("""insert into market.market_calendars(calendar_id,version,timezone,source,effective_from)
            values('CONTROLLED_PAPER','v1','Asia/Shanghai','CONTROLLED_PAPER_FIXTURE','2024-01-01')""")
        await connection.executemany("""insert into market.market_calendar_sessions(calendar_id,calendar_version,trading_date,
            session_no,open_at,close_at,is_trading_day) values('CONTROLLED_PAPER','v1',$1,1,$2,$3,true)""",
            [(row.open_time.date(),row.open_time,row.close_time) for row in (previous,current,following)])
        await connection.execute("""insert into market.instrument_trading_specs(instrument_id,spec_version,effective_from,
            quantity_unit,quantity_increment,min_quantity,price_increment,market_calendar_id,market_calendar_version)
            values($1,'controlled-paper-v1',clock_timestamp()-interval '1 day','SHARE',100,100,.01,'CONTROLLED_PAPER','v1')""",current.instrument_id)
    finally:
        await connection.close()
    return SimpleNamespace(previous=previous,current=current,following=following)


@pytest_asyncio.fixture
async def f1_fixture(fresh_database_url,tmp_path,request):
    """Controlled daily OHLCV with explicit fixture sessions, never market history."""
    pytest.importorskip("pyarrow")
    import asyncpg
    from datetime import datetime,timedelta,timezone
    from decimal import Decimal
    import math
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar,BarSource
    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
    from platforms.data_hub.application.snapshot_service import DatasetSnapshotService,SnapshotRequest
    from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
    instrument=getattr(request,'param','EQUITY:CN.SSE:600519')
    assert re.fullmatch(r'EQUITY:CN\.SSE:6005[0-9]{2}',instrument)
    source=BarSource("parquet_replay","CONTROLLED_F1_FIXTURE","fixture-mapping-v1","fixture-canonical-v1")
    day=datetime(2025,1,2,1,30,tzinfo=timezone.utc)
    bars=[]
    while len(bars)<300:
        if day.weekday()<5:
            index=len(bars)
            price=Decimal(str(10+index*0.03+math.sin(index/8)*0.4)).quantize(Decimal("0.01"))
            bars.append(CanonicalMarketBar(instrument,CanonicalTimeframe.D1,day,day+timedelta(hours=5,minutes=30),
                price,price+Decimal("0.02"),price-Decimal("0.02"),price,Decimal("1000000"),price*1000000,"CNY","LAST","SHARE",True,source))
        day+=timedelta(days=1)
    connection=await asyncpg.connect(fresh_database_url)
    await connection.execute("""insert into market.instruments(instrument_id,asset_class,venue_id,symbol,display_name,quote_currency,volume_unit)
        values($1,'EQUITY','CN.SSE',$2,'CONTROLLED_F1_FIXTURE','CNY','SHARE') on conflict(instrument_id) do nothing""",
        instrument,instrument.rsplit(':',1)[-1])
    await connection.execute("""insert into market.market_calendars(calendar_id,version,timezone,source,effective_from)
        values ('CONTROLLED_F1','v1','Asia/Shanghai','CONTROLLED_F1_FIXTURE','2025-01-01')""")
    await connection.executemany("""insert into market.market_calendar_sessions(calendar_id,calendar_version,trading_date,
        session_no,open_at,close_at,is_trading_day) values ('CONTROLLED_F1','v1',$1,1,$2,$3,true)""",
        [(bar.open_time.date(),bar.open_time,bar.close_time) for bar in bars])
    await connection.execute("""insert into market.instrument_trading_specs(instrument_id,spec_version,effective_from,
        quantity_unit,quantity_increment,min_quantity,price_increment,market_calendar_id,market_calendar_version)
        values ($1,'controlled-f1-v1',now()-interval '1 day','SHARE',100,100,.01,'CONTROLLED_F1','v1')""",instrument)
    # Explicit, stable rights for this isolated historical fixture. Do not make
    # its validity hinge on a newly created wall-clock boundary on Docker/Windows.
    # Production profile creation and all future/expiry authorization tests keep
    # using the real database clock and are not relaxed.
    from platforms.data_hub.application.data_policy import resolve_profile
    async with connection.transaction():
        profile=await resolve_profile(connection,'parquet_replay','EQUITY')
        await connection.execute("update market.data_profiles set effective_from='2025-01-01T00:00:00+00:00' where data_profile_id=$1::uuid",profile['data_profile_id'])
    await connection.close()
    store=FilesystemArtifactStore(tmp_path/"f1-objects")
    service=DatasetSnapshotService(database_url=fresh_database_url,artifact_store=store,
        query_bars=SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(bars=tuple(bars)))),history_reader=None)
    try:
        snapshot=await service.create(SnapshotRequest("parquet_replay",instrument,CanonicalTimeframe.D1,min_bars=300,max_bars=300),idempotency_key="controlled-f1-fixture")
        yield SimpleNamespace(snapshot=snapshot,snapshots=service,store=store,root=tmp_path/"f1-objects",bars=bars)
    finally:
        await service.close()


@pytest_asyncio.fixture
async def consumption(fresh_database_url):
    import asyncpg
    from types import SimpleNamespace
    from tests.market_consumer_support import Reader,TransactionalEffects
    from platforms.shared.adapters.postgres.consumer_repository import PostgresConsumerRepository
    from platforms.trading_hub.application.closed_bar_consumer import ClosedBarConsumer
    connection=await asyncpg.connect(fresh_database_url)
    await connection.execute('create table core.test_consumer_effects(value integer not null)')
    repository=PostgresConsumerRepository(fresh_database_url)
    reader,matcher=Reader(),TransactionalEffects()
    processor=ClosedBarConsumer(repository=repository,reader=reader,matcher=matcher)
    try:
        yield SimpleNamespace(connection=connection,repository=repository,reader=reader,matcher=matcher,processor=processor)
    finally:
        await connection.close()
        await repository.close()
