import asyncpg

from scripts.workflow_baseline import database_manifest


async def test_snapshot_fingerprint_preserves_decimal_and_detects_updates(fresh_database_url):
    connection = await asyncpg.connect(fresh_database_url)
    try:
        await connection.execute('create table public.baseline_probe(amount numeric(30,8)); insert into public.baseline_probe values(100.00000001)')
        before = await database_manifest(connection)
        assert before == await database_manifest(connection)
        await connection.execute('update public.baseline_probe set amount=100.00000002')
        after = await database_manifest(connection)
        assert before['public.baseline_probe'] != after['public.baseline_probe']
        assert before['core.tenants'] == after['core.tenants']
    finally:
        await connection.close()
