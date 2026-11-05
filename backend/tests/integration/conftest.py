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
