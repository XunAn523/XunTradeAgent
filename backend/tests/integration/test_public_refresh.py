"""Fresh PG only. No crawlers, broker or runtime accounts."""
import asyncio
from dataclasses import replace
from unittest.mock import patch

import pytest

from platforms.data_hub.application.market_data_collector import MarketDataCollector, CollectionPriority
from platforms.data_hub.domain.market_query import BarQuery, Adjustment
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.shared.adapters.postgres.collection_tasks import CollectionTasks


@pytest.mark.integration
async def test_refresh_cross_window_lock_cooldown_and_identity(fresh_database_url):
    repo = CollectionTasks(fresh_database_url)
    collector = MarketDataCollector(None, None, None, None)
    collector._dispatch = repo
    query = BarQuery('eastmoney_public', 'EQUITY:CN.SSE:600519', CanonicalTimeframe.D1)
    try:
        pool = await repo.pool()
        with patch('platforms.data_hub.application.market_data_collector.time') as clock:
            clock.time.side_effect = iter(range(10, 300, 2))
            jobs = await asyncio.gather(*(collector.request_bars(query) for _ in range(16)))
            assert len(set(jobs)) == 1
            key = jobs[0]
            assert await pool.fetchval("select count(*) from core.dispatch_tasks") == 1
            assert await pool.fetchval("select count(*) from core.outbox_events where aggregate_type='dispatch'") == 1
            lease = await repo.claim(key, 'market-interactive', 'test-worker')
            assert await collector.request_bars(query) == key
            await repo.finish(key, str(lease['lease_token']), completed=False, error="ProviderUnavailableError",
                              detail={"deferred": True, "reason": "CIRCUIT_OPEN", "retry_after_seconds": 60})
            before = await repo.get(key)
            assert before['state'] == 'WAITING' and before['failure_count'] == 0
            assert (before['eligible_at'] - before['created_at']).total_seconds() >= 60
            assert await collector.request_bars(query) == key
            assert await repo.get(key) == before
            assert await repo.claim(key, 'market-interactive', 'too-early') is None
            explicit = await collector.request_bars(query, request_identity='workflow:fixed:1')
            assert explicit != key
            assert await collector.request_bars(query, request_identity='workflow:fixed:1') == explicit
            with pytest.raises(ValueError, match="different content"):
                await collector.request_bars(replace(query, limit=9), request_identity='workflow:fixed:1')
            others = [await collector.request_bars(replace(query, **options)) for options in (
                {'limit': 10}, {'include_forming': True}, {'adjustment': Adjustment.FORWARD},
                {'provider_id': 'tencent_cn_public'}, {'instrument_id': 'EQUITY:CN.SSE:600036'})]
            others.append(await collector.request_bars(query, priority=CollectionPriority.BACKGROUND))
            assert len(set([key, explicit] + others)) == 8
            for slot in (1, 2, 2):
                await collector.sample(query.provider_id, query.instrument_id, slot, tape=True)
            assert await pool.fetchval("select count(*) from core.dispatch_tasks where aggregate_id like 'sample:%'") == 4
            await pool.execute("update core.dispatch_tasks set eligible_at=now() where dispatch_id=$1::uuid", key)
            lease = await repo.claim(key, 'market-interactive', 'contract-validation')
            await repo.finish(key, str(lease['lease_token']), completed=False, error='ValueError',
                              detail={'retryable': False})
            redrive = await repo.redrive(key, key='redrive:fixed', reason='repaired')
            fresh = await collector.request_bars(query)
            assert fresh not in {str(redrive['new_dispatch_id']), key, explicit}
            lease = await repo.claim(fresh, 'market-interactive', 'fixed')
            await repo.finish(fresh, str(lease['lease_token']), completed=True)
            assert await collector.request_bars(query) != fresh
    finally:
        await collector.close()
