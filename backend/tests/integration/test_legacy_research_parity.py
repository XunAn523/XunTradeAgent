"""Shared calculation, actual Parquet/PG restart and transaction boundaries."""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
from platforms.factor_hub.application.mvp_research_service import MvpResearchService
from platforms.factor_hub.application.postgres_research_service import PostgresResearchService


@pytest.mark.integration
async def test_memory_and_persisted_legacy_results_match_and_survive_restart(fresh_database_url, f1_fixture):
    query = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(bars=tuple(f1_fixture.bars))))
    memory = MvpResearchService(query, None)
    def service():
        snapshots = DatasetSnapshotService(database_url=fresh_database_url, artifact_store=f1_fixture.store,
            query_bars=query, history_reader=None)
        return PostgresResearchService(query, None, database_url=fresh_database_url,
            artifact_store=f1_fixture.store, snapshots=snapshots)
    durable = service()
    saved = []
    try:
        arguments = ('parquet_replay', f1_fixture.bars[0].instrument_id, CanonicalTimeframe.D1, 300)
        transient = await memory.create_factor_run(*arguments)
        persisted = await durable.create_factor_run(*arguments, idempotency_key='shared-legacy-calculation')
        left = {item['formula']: item for item in transient['candidates']}
        right = {item['formula']: item for item in persisted['candidates']}
        assert left.keys() == right.keys() and len(left) == 3
        fields = ('revision', 'formula', 'engine_id', 'state', 'validation_origin', 'validation_state', 'can_publish',
            'metrics', 'coefficient_summary', 'coefficient_series', 'equity_curve', 'trades')
        for formula in left:
            assert {key: left[formula][key] for key in fields} == {key: right[formula][key] for key in fields}
            first = await memory.create_backtest('factor', left[formula]['factor_id'], 100000, 12)
            second = await durable.create_backtest('factor', right[formula]['factor_id'], 100000, 12)
            comparison = ('state', 'engine_version', 'validation_origin', 'independent_test', 'initial_cash',
                'initial_position', 'metrics', 'equity_curve', 'trades', 'final_cash', 'final_position', 'fill_policy', 'execution_assumptions')
            assert {key: first[key] for key in comparison} == {key: second[key] for key in comparison}
            saved.append(second)
        with pytest.raises(MiningConflict):
            await durable.publish_factor(persisted['candidates'][0]['factor_id'])
        await durable.close(); durable = service()
        assert await durable.get_run(persisted['run_id']) == persisted
        assert await durable.create_factor_run(*arguments, idempotency_key='shared-legacy-calculation') == persisted
        for result in saved:
            assert await durable.get_backtest(result['run_id']) == result
        pool = await durable._get_pool()
        assert await pool.fetchval('select count(*) from factor.factor_runs') == 1
        assert await pool.fetchval('select count(*) from factor.factor_revisions') == 3
        assert await pool.fetchval("select count(*) from core.outbox_events where event_type='factor.run.completed.v1'") == 1
        # Fail at the last database effect, after candidate/summary writes.
        original_append = durable._outbox.append
        durable._outbox.append = AsyncMock(side_effect=RuntimeError('controlled outbox failure'))
        with pytest.raises(RuntimeError, match='controlled outbox failure'):
            await durable.create_factor_run(*arguments, idempotency_key='rolled-back-legacy-calculation')
        assert await pool.fetchval('select count(*) from factor.factor_runs') == 1
        assert await pool.fetchval('select count(*) from factor.factor_revisions') == 3
        assert await pool.fetchval("select count(*) from core.outbox_events where event_type='factor.run.completed.v1'") == 1
        assert await durable.get_run(persisted['run_id']) == persisted
        assert not await pool.fetchval("select exists(select 1 from factor.factor_validation_reports where report_scope='LEGACY' and passed)")
        durable._outbox.append = original_append
        repeated = await durable.create_factor_run(*arguments, idempotency_key='next-legacy-revision')
        assert repeated['run_id'] != persisted['run_id']
        assert {item['formula']: (item['factor_id'], item['revision']) for item in repeated['candidates']} == {
            item['formula']: (item['factor_id'], 2) for item in persisted['candidates']}
        assert await pool.fetchval('select count(*) from factor.factor_definitions') == 3
        assert await pool.fetchval('select count(*) from factor.factor_revisions') == 6
        assert await pool.fetchval('select count(*) from factor.factor_runs') == 2
        assert await pool.fetchval("select count(*) from core.outbox_events where event_type='factor.run.completed.v1'") == 2
        assert await durable.get_run(persisted['run_id']) == persisted
        tables = ('backtest.backtest_runs', 'backtest.backtest_run_events', 'backtest.backtest_reports', 'core.outbox_events')
        before = tuple([await pool.fetchval('select count(*) from ' + table) for table in tables])
        durable._outbox.append = AsyncMock(side_effect=RuntimeError('controlled backtest notification failure'))
        with pytest.raises(RuntimeError, match='controlled backtest notification failure'):
            await durable.create_backtest('factor', repeated['candidates'][0]['factor_id'], 50000, 0)
        assert tuple([await pool.fetchval('select count(*) from ' + table) for table in tables]) == before
        for result in saved:
            assert await durable.get_backtest(result['run_id']) == result
    finally:
        await durable.close()
