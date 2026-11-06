import asyncio
from uuid import uuid4

import pytest

from platforms.shared.adapters.postgres.consumer_repository import PostgresConsumerRepository
from platforms.shared.adapters.postgres.consumer_replay_repository import PostgresConsumerReplayRepository
from platforms.shared.kernel.consumer_replay import ConsumerReplayConflict,ConsumerReplayLeaseLost
from platforms.trading_hub.application.closed_bar_consumer import ClosedBarConsumer,ConsumptionBudget
from platforms.trading_hub.application.consumer_replay_worker import ConsumerReplayWorker
from tests.market_consumer_support import message


async def quarantined(state):
    state.reader.missing=100
    state.processor.budget=ConsumptionBudget(max_attempts=1)
    original=await state.processor.process(message())
    assert original['state']=='QUARANTINED'
    state.reader.missing=0
    return original


def queue_for(state,database_url):
    return PostgresConsumerReplayRepository(database_url,consumer_name=state.repository.consumer_name)


def worker_for(queue,state):
    return ConsumerReplayWorker(queue,lambda bound:ClosedBarConsumer(repository=bound,reader=state.reader,matcher=state.matcher),retry_seconds=.01)


@pytest.mark.integration
async def test_replay_is_durable_idempotent_and_keeps_original_quarantine(consumption,fresh_database_url):
    state=consumption
    original=await quarantined(state)
    queue=queue_for(state,fresh_database_url)
    try:
        requests=await asyncio.gather(*(queue.submit(original['delivery_id'],reason='controlled projection recovered',request_key='projection-replay') for _ in range(10)))
        assert len({row['replay_id'] for row in requests})==1
        request=requests[0]
        with pytest.raises(ConsumerReplayConflict):
            await queue.submit(original['delivery_id'],reason='different reason',request_key='projection-replay')
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==0
        await queue.close()
        queue=queue_for(state,fresh_database_url)
        result=await worker_for(queue,state).run_once()
        assert result['state']=='SUCCEEDED' and result['replay_id']==request['replay_id']
        assert (await state.repository.get(original['delivery_id']))['state']=='QUARANTINED'
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1
        assert await state.connection.fetchval('select count(*) from core.consumer_market_effects')==1
        assert (await queue.list_deliveries())[0]['replay_state']=='SUCCEEDED'
        second=await queue.submit(original['delivery_id'],reason='controlled verify after recovery',request_key='second-projection-replay')
        assert second['generation']==2
        assert (await worker_for(queue,state).run_once())['result']['reason']=='DUPLICATE_BAR'
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1
    finally:
        await queue.close()


@pytest.mark.integration
async def test_replay_effect_and_receipt_commit_survive_missing_queue_completion(consumption,fresh_database_url,monkeypatch):
    state=consumption
    original=await quarantined(state)
    queue=queue_for(state,fresh_database_url)
    class Crash(BaseException):
        pass
    try:
        request=await queue.submit(original['delivery_id'],reason='recover receipt',request_key='receipt-recovery')
        complete=queue.complete
        async def failed(*args):
            raise Crash()
        monkeypatch.setattr(queue,'complete',failed)
        with pytest.raises(Crash):
            await worker_for(queue,state).run_once()
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1
        await state.connection.execute("update core.consumer_replay_requests set lease_until=clock_timestamp()-interval '1 second'")
        monkeypatch.setattr(queue,'complete',complete)
        result=await worker_for(queue,state).run_once()
        assert result['state']=='SUCCEEDED' and result['replay_id']==request['replay_id']
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1
        assert await state.connection.fetchval("select count(*) from core.audit_events where event_type='consumer.replay.interrupted'")==1
    finally:
        await queue.close()


@pytest.mark.integration
async def test_expired_replay_rolls_back_business_effect_and_old_token_cannot_commit(consumption,fresh_database_url):
    state=consumption
    original=await quarantined(state)
    queue=queue_for(state,fresh_database_url)
    bound=None
    try:
        request=await queue.submit(original['delivery_id'],reason='recover after interrupted owner',request_key='fenced-replay-request')
        old=await queue.claim('old-worker',lease_seconds=1)
        bound=PostgresConsumerRepository(fresh_database_url,consumer_name=queue.consumer_name,replay=queue.binding(old))
        incoming=await queue.original_message(old)
        processor=ClosedBarConsumer(repository=bound,reader=state.reader,matcher=state.matcher)
        # Observe once to allocate the recovery generation's normal identities.
        # Drive the existing processor, with a real effect that crosses expiry.
        match=state.matcher.match_closed_bar
        async def delayed(item,*,connection):
            await match(item,connection=connection)
            await asyncio.sleep(1.1)
            return 1
        state.matcher.match_closed_bar=delayed
        with pytest.raises(ConsumerReplayLeaseLost):
            await processor.process(incoming)
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==0
        state.matcher.match_closed_bar=match
        fresh=await queue.claim('new-worker')
        assert fresh['replay_id']==old['replay_id'] and fresh['lease_token']!=old['lease_token']
        assert not await queue.complete(old['replay_id'],old['lease_token'])
        with pytest.raises(ConsumerReplayLeaseLost):
            await processor.process(incoming)
        await queue.release(fresh['replay_id'],fresh['lease_token'],'controlled-worker-restart')
        await state.connection.execute('update core.consumer_replay_requests set available_at=clock_timestamp()')
        assert (await worker_for(queue,state).run_once())['state']=='SUCCEEDED'
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1
    finally:
        if bound: await bound.close()
        await queue.close()


@pytest.mark.integration
async def test_replay_scope_and_active_request_are_not_bypassed(consumption,fresh_database_url):
    state=consumption
    original=await quarantined(state)
    queue=queue_for(state,fresh_database_url)
    foreign=PostgresConsumerReplayRepository(fresh_database_url,tenant_id=str(uuid4()),consumer_name=queue.consumer_name)
    other=PostgresConsumerReplayRepository(fresh_database_url,consumer_name='another-consumer')
    try:
        request=await queue.submit(original['delivery_id'],reason='reviewed input',request_key='scoped-replay-key')
        with pytest.raises(ConsumerReplayConflict,match='active replay'):
            await queue.submit(original['delivery_id'],reason='another reviewer',request_key='different-active-key')
        for outsider in (foreign,other):
            assert await outsider.get_request(request['replay_id']) is None
            assert await outsider.list_deliveries()==[]
            with pytest.raises(ConsumerReplayConflict):
                await outsider.submit(original['delivery_id'],reason='wrong scope',request_key='wrong-scope-request')
        assert await state.connection.fetchval('select count(*) from core.consumer_replay_requests')==1
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==0
    finally:
        await queue.close(); await foreign.close(); await other.close()


@pytest.mark.integration
@pytest.mark.parametrize('corruption',['redacted','changed_bytes','unvalidated','conflict'])
async def test_incomplete_or_conflicting_original_evidence_cannot_create_a_replay(consumption,fresh_database_url,corruption):
    state=consumption
    original=await quarantined(state)
    queue=queue_for(state,fresh_database_url)
    changes={'redacted':"raw_truncated=true,raw_value=''::bytea",'changed_bytes':"raw_value=raw_value||decode('01','hex')",
        'unvalidated':'event_hash=null','conflict':"reason='TRANSPORT_POSITION_CONFLICT'"}
    try:
        await state.connection.execute('update core.consumer_deliveries set '+changes[corruption]+' where delivery_id=$1::uuid',original['delivery_id'])
        with pytest.raises(ConsumerReplayConflict):
            await queue.submit(original['delivery_id'],reason='must reject invalid evidence',request_key='invalid-evidence-key')
        assert await state.connection.fetchval('select count(*) from core.consumer_replay_requests')==0
        assert await state.connection.fetchval('select count(*) from core.consumer_deliveries')==1
    finally:
        await queue.close()


@pytest.mark.integration
async def test_replay_cancellation_rolls_back_a_real_write_and_can_retry(consumption,fresh_database_url):
    state=consumption
    original=await quarantined(state)
    queue=queue_for(state,fresh_database_url)
    entered=asyncio.Event()
    match=state.matcher.match_closed_bar
    async def pause_after_write(item,*,connection):
        await match(item,connection=connection)
        entered.set()
        await asyncio.Future()
    state.matcher.match_closed_bar=pause_after_write
    try:
        request=await queue.submit(original['delivery_id'],reason='recover interrupted transaction',request_key='cancelled-transaction-replay')
        worker=ConsumerReplayWorker(queue,lambda bound:ClosedBarConsumer(repository=bound,reader=state.reader,matcher=state.matcher),attempt_timeout_seconds=2)
        running=asyncio.create_task(worker.run_once())
        await asyncio.wait_for(entered.wait(),timeout=5)
        interrupted=await running
        assert interrupted['state']=='QUEUED' and interrupted['error_class']=='TimeoutError'
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==0
        assert await state.connection.fetchval('select count(*) from core.consumer_market_effects')==0
        state.matcher.match_closed_bar=match
        await state.connection.execute('update core.consumer_replay_requests set available_at=clock_timestamp()')
        recovered=await worker_for(queue,state).run_once()
        assert recovered['state']=='SUCCEEDED' and recovered['replay_id']==request['replay_id']
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1
    finally:
        await queue.close()


@pytest.mark.integration
async def test_three_crashed_replay_attempts_stop_without_resetting_history(consumption,fresh_database_url):
    state=consumption
    original=await quarantined(state)
    queue=queue_for(state,fresh_database_url)
    try:
        request=await queue.submit(original['delivery_id'],reason='bounded recovery',request_key='bounded-replay-attempts')
        for index in range(3):
            owned=await queue.claim('crashed-'+str(index))
            assert owned['attempt_count']==index+1
            await state.connection.execute("update core.consumer_replay_requests set lease_until=clock_timestamp()-interval '1 second' where replay_id=$1::uuid",owned['replay_id'])
        ended=await queue.claim('after-budget')
        assert ended['handled_without_execution'] and ended['request']['state']=='FAILED'
        assert await queue.claim('nothing-left') is None
        assert (await queue.get_request(request['replay_id']))['attempt_count']==3
        assert await state.connection.fetchval("select count(*) from core.audit_events where event_type='consumer.replay.interrupted'")==3
        replacement=await queue.submit(original['delivery_id'],reason='new explicit recovery after repair',request_key='new-bounded-recovery')
        assert replacement['generation']==2
        assert (await worker_for(queue,state).run_once())['state']=='SUCCEEDED'
    finally:
        await queue.close()


@pytest.mark.integration
async def test_replay_rechecks_current_paper_permission_and_keeps_failed_generation(consumption,fresh_database_url):
    from platforms.data_hub.application.data_policy import resolve_profile
    state=consumption
    queue=queue_for(state,fresh_database_url)
    try:
        async with state.connection.transaction():
            await resolve_profile(state.connection,'parquet_replay','EQUITY')
            await state.connection.execute("update market.data_profiles set allow_paper=false where provider_id='parquet_replay'")
        original=await state.processor.process(message())
        assert original['reason']=='DATA_USE_DENIED'
        await queue.submit(original['delivery_id'],reason='review current permission',request_key='denied-permission-replay')
        denied=await worker_for(queue,state).run_once()
        assert denied['state']=='QUARANTINED' and denied['result']['reason']=='DATA_USE_DENIED'
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==0
        await state.connection.execute("update market.data_profiles set allow_paper=true where provider_id='parquet_replay'")
        await queue.submit(original['delivery_id'],reason='permission restored',request_key='restored-permission-replay')
        assert (await worker_for(queue,state).run_once())['state']=='SUCCEEDED'
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1
        assert await state.connection.fetchval("select count(*) from core.consumer_deliveries where state='QUARANTINED'")==2
    finally:
        await queue.close()


@pytest.mark.integration
async def test_replay_of_original_closed_fact_fills_paper_once_with_original_cash_rules(consumption,fresh_database_url,f1_fixture):
    import json
    from types import SimpleNamespace
    from decimal import Decimal
    from platforms.shared.kernel.events import EventEnvelope
    from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
    from tests.market_consumer_support import Reader
    from tests.paper_ledger_support import versioned_order
    state=consumption
    matcher=PostgresPaperMatchingService(fresh_database_url)
    queue=queue_for(state,fresh_database_url)
    previous,current=f1_fixture.bars[:2]
    reader=Reader(missing=100,item=current)
    event=EventEnvelope.create('market.bar.closed.v1',{'provider_id':current.source.provider_id,'instrument_id':current.instrument_id,
        'timeframe':current.timeframe.value,'open_time':current.open_time.isoformat(),'revision':current.revision},
        dedup_key='controlled-paper-recovery',tenant_id=queue.tenant_id)
    incoming=SimpleNamespace(topic=event.event_type,partition=0,offset=0,value=json.dumps(event.to_dict()).encode())
    try:
        await matcher.match_closed_bar(previous)
        order=await versioned_order(fresh_database_url,state.connection,previous)
        original=await ClosedBarConsumer(repository=state.repository,reader=reader,matcher=matcher,
            budget=ConsumptionBudget(max_attempts=1)).process(incoming)
        assert original['state']=='QUARANTINED'
        assert await state.connection.fetchval('select count(*) from trading.fills')==0
        await queue.submit(original['delivery_id'],reason='exact Paper fact is now available',request_key='paper-fact-recovery')
        reader.missing=0
        worker=ConsumerReplayWorker(queue,lambda bound:ClosedBarConsumer(repository=bound,reader=reader,matcher=matcher))
        assert (await worker.run_once())['state']=='SUCCEEDED'
        assert await state.connection.fetchval('select order_id::text from trading.fills')==order.order_id
        assert await state.connection.fetchval('select fee from trading.fills')==5
        assert await state.connection.fetchval('select available_cash from trading.account_balances')==Decimal('998986.00')
        assert await state.connection.fetchval('select sum(amount) from trading.cash_ledger_entries')==Decimal('998986.00')
        await queue.submit(original['delivery_id'],reason='confirm already recovered Paper receipt',request_key='second-paper-fact-recovery')
        assert (await worker.run_once())['result']['reason']=='DUPLICATE_BAR'
        assert await state.connection.fetchval('select count(*) from trading.fills')==1
    finally:
        await queue.close(); await matcher.close()


@pytest.mark.integration
async def test_operator_cli_lists_requests_and_reads_durable_status(consumption,fresh_database_url):
    import json,os,sys
    state=consumption
    original=await quarantined(state)
    environment={**os.environ,'DATABASE_URL':fresh_database_url,'XUNTRADE_LOAD_LOCAL_CONFIG':'0','PYTHONUTF8':'1'}
    async def command(*args):
        process=await asyncio.create_subprocess_exec(sys.executable,'-m','scripts.replay_market_deliveries',
            '--consumer-name',state.repository.consumer_name,*args,env=environment,stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.PIPE)
        output,error=await asyncio.wait_for(process.communicate(),timeout=20)
        assert process.returncode==0,error.decode('utf-8')
        assert b'raw_value' not in output and b'lease_token' not in output
        return json.loads(output)
    listed=await command('list','--limit','1')
    assert listed[0]['delivery_id']==original['delivery_id']
    created=await command('request','--delivery-id',original['delivery_id'],'--reason','controlled command line recovery')
    repeated=await command('request','--delivery-id',original['delivery_id'],'--reason','controlled command line recovery')
    assert created['replay_id']==repeated['replay_id'] and created['state']=='QUEUED'
    queue=queue_for(state,fresh_database_url)
    try:
        assert (await worker_for(queue,state).run_once())['state']=='SUCCEEDED'
        status=await command('status','--replay-id',created['replay_id'])
        assert status['state']=='SUCCEEDED'
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1
    finally:
        await queue.close()
