"""Controlled PG-only daily close races. No live clock changes or runtime evidence."""
import asyncio
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
from platforms.workflow_hub.application import pa_close_boundary
from platforms.workflow_hub.application.pa_orders import PAOrders
from tests.integration import test_pa_execution
from tests.integration.test_pa_execution import execution_case, controlled_accept

pytestmark = pytest.mark.integration


@pytest.fixture
def dispatch_environment(fresh_database_url, monkeypatch):
    # The shared acceptance fixture normally uploads the bars to ClickHouse.
    # Only the PG matcher consumes the bars in this suite.
    store = SimpleNamespace(facts=SimpleNamespace(append_bar_revisions=AsyncMock()), close=AsyncMock())
    monkeypatch.setattr(test_pa_execution, 'AnalyticsStore', lambda url: store)
    monkeypatch.setenv('DATABASE_URL', fresh_database_url)
    return fresh_database_url


async def prepare(f, *, exact=True):
    reference = f.bars[-2]
    until = await f.pool.fetchval("select clock_timestamp() + interval '12 seconds'")
    order, _, plan_id = await controlled_accept(f, bar=reference, valid_until=until)
    dispatch = str(await f.pool.fetchval(
        'select dispatch_id from pa.expiry_requests where plan_id=$1::uuid', plan_id))
    assert await f.pa.claim(dispatch, 'pa-workflow', 'early-expiry') is None
    # Test-only short session on the frozen synthetic calendar. No changes to
    # the plan, authority, DB time or the production calendar.
    bar = replace(f.bars[-1], open_time=until - timedelta(seconds=1), close_time=until,
                  volume=Decimal('2000'), open=reference.close, close=reference.close,
                  high=reference.close + Decimal('.02'), low=reference.close - Decimal('.02'))
    if exact:
        result = await f.pool.execute("""update market.market_calendar_sessions s
            set open_at=$1, close_at=$2, breaks='[]'::jsonb from trading.order_intents i
            where s.calendar_id=i.execution_context->>'calendar_id'
              and s.calendar_version=i.execution_context->>'calendar_version'
              and s.open_at=$3 and s.is_trading_day""", bar.open_time, until, f.bars[-1].open_time)
        assert result == 'UPDATE 1'
    matcher = PostgresPaperMatchingService(f.pa.database_url)
    try:
        assert await matcher.match_closed_bar(reference) == 0
    finally:
        await matcher.close()
    async with asyncio.timeout(16):
        while await f.pool.fetchval('select clock_timestamp()') < until:
            await asyncio.sleep(.025)
    grant = await f.pa.claim(dispatch, 'pa-workflow', 'pg-expiry')
    assert grant is not None
    return order.order_id, PAOrders(f.pa, f.execution.writer.ledger), grant, bar


async def assert_terminal(f, orders, grant, order_id, status, *, cancelled=True):
    assert await orders.execute_expiry(grant) is True
    assert await orders.execute_expiry(grant) is True
    rows = await f.pool.fetch('select receipt from pa.plan_terminations')
    assert len(rows) == 1
    receipt = decoded(rows[0]['receipt'])
    assert receipt['close_evidence'] == {order_id: status}
    assert receipt['cancelled_orders'] == ([order_id] if cancelled else [])
    assert await f.pool.fetchval('select status from trading.orders') == 'CANCELLED'
    reasons = await f.pool.fetch("""select payload->>'reason' as reason from trading.order_events
        where order_id=$1::uuid and payload->>'reason' in ('PA_PLAN_EXPIRED','PA_CLOSE_FACT_TIMEOUT')""", order_id)
    assert [r['reason'] for r in reasons] == [
        'PA_CLOSE_FACT_TIMEOUT' if status == 'PA_CLOSE_FACT_TIMEOUT' else 'PA_PLAN_EXPIRED']


@pytest.mark.parametrize('commit', [True, False])
async def test_pa_expiry_observes_only_committed_close(execution_case, monkeypatch, commit):
    f = execution_case
    order_id, orders, grant, bar = await prepare(f)
    assert await orders.execute_expiry(grant) is False
    assert await f.pool.fetchval('select count(*) from pa.plan_terminations') == 0
    assert await f.pool.fetchval('select status from trading.orders') == 'ACCEPTED'
    matcher = PostgresPaperMatchingService(f.pa.database_url)
    expiry = None
    try:
        async with f.pool.acquire() as c:
            tx = c.transaction()
            await tx.start()
            try:
                assert await matcher.match_closed_bar(bar, connection=c) == 1
                assert await c.fetchval('select status from trading.orders') == 'PARTIALLY_FILLED'
                expiry = asyncio.create_task(orders.execute_expiry(grant))
                # Observe a real backend blocked by this transaction before releasing it.
                # Use an independent, autocommit observer. The matching transaction's
                # pg_stat_activity snapshot can predate the expiry connection.
                async with asyncio.timeout(6):
                    while not await f.pool.fetchval("""select exists(select from pg_stat_activity
                            where datname=current_database() and $1::int=any(pg_blocking_pids(pid)))""",
                            c.get_server_pid()):
                        assert not expiry.done()
                        await asyncio.sleep(.01)
                assert await f.pool.fetchval('select count(*) from trading.fills') == 0
            except BaseException:
                await tx.rollback()
                raise
            if commit:
                await tx.commit()
            else:
                await tx.rollback()
        assert await asyncio.wait_for(expiry, 4) is commit
        if commit:
            await assert_terminal(f, orders, grant, order_id, 'PROCESSED')
            assert await matcher.match_closed_bar(bar) == 0
            assert await f.pool.fetchval('select count(*) from trading.fills') == 1
            assert await f.pool.fetchval('select net_quantity from trading.positions') == 100
            assert await f.pool.fetchval("""select remaining_quantity from trading.protective_exit_rules
                where state='V1_ACTIVE'""") == 100
        else:
            assert await f.pool.fetchval('select count(*) from pa.plan_terminations') == 0
            assert await f.pool.fetchval('select count(*) from trading.fills') == 0
            assert await f.pool.fetchval('select count(*) from trading.paper_market_bars where close_time=$1', bar.close_time) == 0
            monkeypatch.setattr(pa_close_boundary, 'GRACE_SECONDS', 0)
            await assert_terminal(f, orders, grant, order_id, 'PA_CLOSE_FACT_TIMEOUT')
            assert await matcher.match_closed_bar(bar) == 0
            assert await f.pool.fetchval('select count(*) from trading.fills') == 0
    finally:
        if expiry is not None:
            expiry.cancel()
            await asyncio.gather(expiry, return_exceptions=True)
        await matcher.close()


async def test_pa_timeout_rejects_late_match_before_expiry_worker(execution_case, monkeypatch):
    f = execution_case
    order_id, orders, grant, bar = await prepare(f)
    monkeypatch.setattr(pa_close_boundary, 'GRACE_SECONDS', 0)
    matcher = PostgresPaperMatchingService(f.pa.database_url)
    try:
        assert await matcher.match_closed_bar(bar) == 0
        assert await f.pool.fetchval('select count(*) from trading.fills') == 0
        await assert_terminal(f, orders, grant, order_id, 'PA_CLOSE_FACT_TIMEOUT', cancelled=False)
    finally:
        await matcher.close()


async def test_pa_non_close_expiry_never_waits(execution_case):
    f = execution_case
    order_id, orders, grant, _ = await prepare(f, exact=False)
    await assert_terminal(f, orders, grant, order_id, 'NOT_APPLICABLE')
