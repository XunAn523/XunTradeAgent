import asyncio
from dataclasses import replace
from datetime import timedelta
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest

from apps.trading_service.paper_matching_worker import process_until_terminal,PartitionOwnershipLost
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.shared.adapters.postgres.consumer_repository import PostgresConsumerRepository
from platforms.trading_hub.application.closed_bar_consumer import ClosedBarConsumer,ConsumptionBudget
from tests.market_consumer_support import bar,message


@pytest.mark.integration
async def test_fact_late_waits_without_committing_then_only_commits_current_partition(consumption):
    state=consumption
    state.reader.missing=2
    committed=[]
    incoming=message(offset=41,partition=3)
    async def commit(topic,partition,offset):
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1
        assert await state.connection.fetchval("select state from core.consumer_deliveries")=='SUCCEEDED'
        committed.append((topic,partition,offset))
    outcome=await process_until_terminal(incoming,state.processor,commit,retry_seconds=.01)
    assert outcome['state']=='SUCCEEDED' and outcome['attempt_count']==3
    assert committed==[('market.bar.closed.v1',3,42)]
    assert all(query['provider_id']=='parquet_replay' and query['revision']==1 and query['start_at']==bar().open_time
        and query['end_at']==bar().open_time and query['limit']==1 for query in state.reader.queries)


@pytest.mark.integration
async def test_business_transaction_rolls_back_and_restart_or_duplicate_cannot_apply_twice(consumption,fresh_database_url):
    state=consumption
    incoming=message()
    state.matcher.fail=True
    failed=await state.processor.process(incoming)
    assert failed['state']=='WAITING_FOR_DATA'
    assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==0
    assert await state.connection.fetchval('select count(*) from core.consumer_market_effects')==0
    state.matcher.fail=False
    committed=[]
    async def commit(topic,partition,offset):
        if not committed:
            committed.append('broker-ack-lost')
            raise OSError('controlled commit failure')
        committed.append(offset)
    succeeded=await process_until_terminal(incoming,state.processor,commit,retry_seconds=.01)
    assert succeeded['state']=='SUCCEEDED' and committed==['broker-ack-lost',1]
    await state.repository.close()
    replacement=PostgresConsumerRepository(fresh_database_url)
    processor=ClosedBarConsumer(repository=replacement,reader=state.reader,matcher=state.matcher)
    try:
        recovered=await processor.process(incoming)
        assert recovered['delivery_id']==succeeded['delivery_id'] and recovered['state']=='SUCCEEDED'
        duplicate=replace_message(incoming,offset=1)
        assert (await processor.process(duplicate))['reason']=='DUPLICATE_BAR'
        assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1
    finally:
        await replacement.close()


def replace_message(incoming,**changes):
    return SimpleNamespace(**{**vars(incoming),**changes})


@pytest.mark.integration
async def test_ten_parallel_deliveries_keep_all_receipts_but_only_one_effect(consumption):
    state=consumption
    first=message()
    results=await asyncio.gather(*(state.processor.process(replace_message(first,offset=index)) for index in range(10)))
    assert all(result['state']=='SUCCEEDED' for result in results)
    assert await state.connection.fetchval('select count(*) from core.consumer_deliveries')==10
    assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1


@pytest.mark.integration
@pytest.mark.parametrize('change',['provider','revision','timeframe','open_time'])
async def test_wrong_fact_never_substitutes_for_requested_scope(consumption,change):
    state=consumption
    actual=bar()
    changes={'provider':{'source':replace(actual.source,provider_id='another-provider')},'revision':{'revision':2},
        'timeframe':{'timeframe':CanonicalTimeframe.H1},'open_time':{'open_time':actual.open_time+timedelta(hours=1)}}
    state.reader.item=replace(actual,**changes[change])
    result=await state.processor.process(message())
    assert result['state']=='QUARANTINED' and result['reason']=='FACT_SCOPE_MISMATCH'
    assert state.matcher.calls==0


@pytest.mark.integration
async def test_revision_event_identity_and_transport_conflicts_remain_quarantined(consumption):
    state=consumption
    incoming=message()
    assert (await state.processor.process(incoming))['state']=='SUCCEEDED'
    envelope=json.loads(incoming.value)
    envelope['payload']['revision']=2
    changed=replace_message(incoming,offset=1,value=json.dumps(envelope).encode())
    assert (await state.processor.process(changed))['reason']=='EVENT_ID_PAYLOAD_CONFLICT'
    envelope['event_id']=str(uuid4())
    revised=replace_message(incoming,offset=2,value=json.dumps(envelope).encode())
    assert (await state.processor.process(revised))['reason']=='BAR_REVISION_OR_REFERENCE_ALREADY_APPLIED'
    conflict=replace_message(incoming,value=json.dumps(envelope).encode())
    assert (await state.processor.process(conflict))['reason']=='TRANSPORT_POSITION_CONFLICT'
    assert await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1


@pytest.mark.integration
async def test_invalid_protocol_source_and_wait_timeout_are_durably_taken_over(consumption):
    state=consumption
    invalid=replace_message(message(),value=b'{bad-json')
    assert (await state.processor.process(invalid))['reason']=='EVENT_SCHEMA_REJECTED'
    envelope=json.loads(message().value)
    envelope['payload']['provider_id']='eastmoney_public'
    denied=replace_message(message(offset=1),value=json.dumps(envelope).encode())
    assert (await state.processor.process(denied))['reason']=='DATA_USE_DENIED'
    state.reader.missing=100
    processor=ClosedBarConsumer(repository=state.repository,reader=state.reader,matcher=state.matcher,budget=ConsumptionBudget(max_attempts=2))
    waiting=message(offset=2)
    assert (await processor.process(waiting))['state']=='WAITING_FOR_DATA'
    exhausted=await processor.process(waiting)
    assert exhausted['state']=='QUARANTINED' and exhausted['reason']=='PROCESSING_RETRY_LIMIT'
    assert exhausted['failure_reason']=='EXACT_FACT_NOT_READY'
    assert state.matcher.calls==0


@pytest.mark.integration
async def test_lost_partition_and_database_outage_do_not_commit_unfinished_work(consumption,monkeypatch):
    state=consumption
    process=state.processor.process
    calls=0
    async def unavailable_then_recover(incoming):
        nonlocal calls
        calls+=1
        if calls==1:
            raise OSError('controlled database outage')
        return await process(incoming)
    monkeypatch.setattr(state.processor,'process',unavailable_then_recover)
    async def revoked(*args):
        raise PartitionOwnershipLost()
    with pytest.raises(PartitionOwnershipLost):
        await process_until_terminal(message(),state.processor,revoked,retry_seconds=.01)
    assert calls==2 and await state.connection.fetchval('select count(*) from core.test_consumer_effects')==1


@pytest.mark.integration
async def test_foreign_tenant_payload_is_redacted_and_never_matches(consumption):
    state=consumption
    incoming=message()
    envelope=json.loads(incoming.value)
    envelope['tenant_id']=str(uuid4())
    result=await state.processor.process(replace_message(incoming,value=json.dumps(envelope).encode()))
    assert result['state']=='QUARANTINED' and result['reason']=='TENANT_SCOPE_MISMATCH'
    row=await state.connection.fetchrow('select raw_value,raw_size,raw_truncated from core.consumer_deliveries')
    assert row['raw_value']==b'' and row['raw_size']>0 and row['raw_truncated']
    assert state.matcher.calls==0 and state.reader.queries==[]


@pytest.mark.integration
async def test_expired_data_wait_has_persisted_timeout_and_original_failure_reason(consumption):
    state=consumption
    state.reader.missing=100
    incoming=message()
    first=await state.processor.process(incoming)
    await state.connection.execute("update core.consumer_deliveries set retry_started_at=now()-interval '121 seconds'")
    second=await state.processor.process(incoming)
    assert second['delivery_id']==first['delivery_id'] and second['state']=='QUARANTINED'
    assert second['reason']=='DATA_WAIT_TIMEOUT' and second['failure_reason']=='EXACT_FACT_NOT_READY'
    assert state.matcher.calls==0


@pytest.mark.integration
async def test_real_paper_matcher_can_join_receipt_transaction(consumption,fresh_database_url,paper_market):
    from platforms.trading_hub.application.paper_matching_service import PostgresPaperMatchingService
    state=consumption
    matcher=PostgresPaperMatchingService(fresh_database_url)
    try:
        with pytest.raises(ValueError,match='active transaction'):
            await matcher.match_closed_bar(bar(),connection=state.connection)
        state.processor.matcher=matcher
        completed=await state.processor.process(message())
        assert completed['state']=='SUCCEEDED' and completed['result']['matched_count']==0
        assert completed['result']['bar']['source']['provider_id']=='parquet_replay'
        assert len(completed['result']['bar_hash'])==64
    finally:
        await matcher.close()
