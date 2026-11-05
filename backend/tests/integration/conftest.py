from pathlib import Path
import os
import re
from urllib.parse import urlparse, urlunparse
from uuid import uuid4

import pytest
import pytest_asyncio


@pytest_asyncio.fixture
async def fresh_database_url():
    url = os.getenv("XUNTRADE_TEST_DATABASE_URL", "")
    if not url:
        pytest.skip("Set an isolated XUNTRADE_TEST_DATABASE_URL")
    parsed = urlparse(url)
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
            for path in sorted(migrations.glob("*.sql")):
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
