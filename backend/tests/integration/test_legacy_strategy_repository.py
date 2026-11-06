"""Legacy strategy units of work retain version, signal and rollback effects."""
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.factor_hub.application.postgres_research_service import PostgresResearchService


@pytest.mark.integration
async def test_legacy_strategy_revisions_signals_and_notifications_share_the_original_transaction(fresh_database_url, f1_fixture):
    service = PostgresResearchService(None, None, database_url=fresh_database_url,
        artifact_store=f1_fixture.store, snapshots=f1_fixture.snapshots)
    try:
        run = await service.create_factor_run('parquet_replay', f1_fixture.bars[0].instrument_id,
            CanonicalTimeframe.D1, 300, idempotency_key='legacy-strategy-transaction-input')
        factor = run['candidates'][0]
        pool = await service._get_pool()
        # Controlled old publication, not a new independently validated factor.
        await pool.execute("update factor.factor_revisions set state='PUBLISHED',validation_state='PASSED' where factor_id=$1::uuid", factor['factor_id'])
        await service._store_factor_result_artifact({**factor, 'state': 'PUBLISHED', 'validation_state': 'PASSED'})
        strategy = await service.create_strategy(factor['factor_id'], 'Historical transaction fixture',
            {'max_target_exposure': .2}, idempotency_key='legacy-strategy-original')
        identifier = strategy['strategy_id']
        assert strategy['revision'] == strategy['factor_revision'] == strategy['signal_count'] == 1
        assert strategy['last_signal']['execution_scope'] == 'RESEARCH'
        assert await service.create_strategy(factor['factor_id'], 'Historical transaction fixture',
            {'max_target_exposure': .2}, idempotency_key='legacy-strategy-original') == strategy
        repeated = await service.evaluate_strategy(identifier)
        assert repeated['signal_count'] == 1 and repeated['last_signal'] == strategy['last_signal']
        paused = await service.set_strategy_state(identifier, 'PAUSED')
        queries = f1_fixture.snapshots._query_bars.execute.await_count
        assert await service.evaluate_strategy(identifier) == paused
        assert f1_fixture.snapshots._query_bars.execute.await_count == queries
        await service.set_strategy_state(identifier, 'ACTIVE')
        revision = await service.create_strategy_revision(identifier, factor['factor_id'], {'max_target_exposure': .1}, 'reduce exposure')
        assert revision['revision'] == 2 and revision['factor_revision'] == 1 and revision['signal_count'] == 1
        assert revision['revision_note'] == 'reduce exposure'
        original_append = service._outbox.append
        service._outbox.append = AsyncMock(side_effect=RuntimeError('controlled strategy notification failure'))
        with pytest.raises(RuntimeError, match='controlled strategy notification failure'):
            await service.create_strategy_revision(identifier, factor['factor_id'], {'max_target_exposure': .05})
        assert (await service.get_strategy(identifier)) == revision
        assert await pool.fetchval('select count(*) from strategy.strategy_revisions where strategy_id=$1::uuid', identifier) == 2
        # A new exact bar revision requires a new signal. Its insert and the
        # strategy timestamps must roll back if the outbox write fails.
        changed = tuple(f1_fixture.bars[:-1]) + (replace(f1_fixture.bars[-1], revision=2),)
        f1_fixture.snapshots._query_bars.execute.return_value = SimpleNamespace(bars=changed)
        with pytest.raises(RuntimeError, match='controlled strategy notification failure'):
            await service.evaluate_strategy(identifier)
        assert await service.get_strategy(identifier) == revision
        assert await pool.fetchval('select count(*) from strategy.strategy_signal_runs where strategy_id=$1::uuid', identifier) == 2
        service._outbox.append = original_append
        evaluated = await service.evaluate_strategy(identifier)
        assert evaluated['revision'] == 2 and evaluated['factor_revision'] == 1 and evaluated['signal_count'] == 2
        assert await pool.fetchval('select count(*) from strategy.strategy_signal_runs where strategy_id=$1::uuid', identifier) == 3
        assert await pool.fetchval("select count(*) from core.outbox_events where event_type='strategy.revision.published.v1'") == 2
        assert await pool.fetchval("select count(*) from core.outbox_events where event_type='strategy.signal.created.v1'") == 3
    finally:
        await service.close()
