"""A migration plan must work with a server-enforced read-only connection."""
import asyncio
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import urlparse

import asyncpg
import pytest


@pytest.mark.integration
async def test_plan_on_existing_database_without_ledger_never_creates_it(fresh_database_url):
    name = urlparse(fresh_database_url).path.lstrip('/')
    assert re.fullmatch('xuntradeagent_test_[0-9a-f]{32}', name)
    connection = await asyncpg.connect(fresh_database_url)
    try:
        assert await connection.fetchval("select to_regclass('schema_migrations')") is None
        await connection.execute(f'alter database "{name}" set default_transaction_read_only=on')
        environment = {**os.environ, 'MIGRATION_DATABASE_URL': fresh_database_url, 'XUNTRADE_LOAD_LOCAL_CONFIG': '0',
            'MIGRATION_DATABASE_OWNER_ROLE': ''}
        result = await asyncio.to_thread(subprocess.run, [sys.executable, '-m', 'scripts.migrate', '--plan'],
            cwd=Path(__file__).parents[2], env=environment, capture_output=True, text=True, timeout=20,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0)
        assert result.returncode == 0, result.stdout + result.stderr
        assert 'pending 0001_' in result.stdout and 'pending 0040_' in result.stdout
        assert await connection.fetchval("select to_regclass('schema_migrations')") is None
    finally:
        await connection.execute(f'alter database "{name}" reset default_transaction_read_only')
        await connection.close()
