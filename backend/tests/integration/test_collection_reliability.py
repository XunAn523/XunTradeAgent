import asyncio,json
from types import SimpleNamespace
import pytest,httpx
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery
from platforms.shared.adapters.postgres.collection_tasks import CollectionTasks,CollectionRedriveConflict
from platforms.shared.kernel.errors import ProviderUnavailableError

pytestmark=pytest.mark.integration

async def test_cooldown_then_network_retry_then_real_kafka_redrive_is_idempotent(dispatch_environment):
    repository=CollectionTasks(dispatch_environment)
    try:
        identifier=await repository.enqueue('market-interactive','controlled','cooldown-task',{'kind':'bars','synthetic':True})
        async def blocked(grant):raise ProviderUnavailableError('do not persist this token',details={'reason':'CIRCUIT_OPEN','stage':'provider_budget','retry_after_seconds':60})
        worker,_=await kafka_delivery(dispatch_environment,'market-interactive',identifier,blocked);await worker.repository.close()
        row=await repository.get(identifier)
        assert row['state']=='WAITING' and row['failure_count']==0
        pool=await repository.pool()
        assert await pool.fetchval('select eligible_at-clock_timestamp()>interval \'55 seconds\' from core.dispatch_tasks where dispatch_id=$1::uuid',identifier)
        assert await repository.claim(identifier,'market-interactive','too-early') is None
        await pool.execute("update core.dispatch_tasks set eligible_at=clock_timestamp()-interval '1 second' where dispatch_id=$1::uuid",identifier)
        grant=await repository.claim(identifier,'market-interactive','permanent-source-error')
        await repository.finish(identifier,str(grant['lease_token']),completed=False,error='ProviderUnavailableError',
            detail={'error_class':'ProviderUnavailableError','reason':'HTTP_STATUS','stage':'upstream_http','http_status':403,'retryable':False,'deferred':False})
        assert (await repository.get(identifier))['state']=='DEAD'
        redrives=await asyncio.gather(*(repository.redrive(identifier,key='controlled-recovery-key',reason='controlled source fixed') for _ in range(4)))
        assert len({str(row['new_dispatch_id']) for row in redrives})==1
        with pytest.raises(CollectionRedriveConflict):await repository.redrive(identifier,key='controlled-recovery-key',reason='changed request')
        with pytest.raises(CollectionRedriveConflict):await repository.redrive(identifier,key='different-recovery-key',reason='controlled source fixed')
        target=str(redrives[0]['new_dispatch_id']);effects=[]
        async def restored(grant):effects.append(grant['aggregate_id']);return True
        worker,record=await kafka_delivery(dispatch_environment,'market-interactive',target,restored)
        try:await worker.process(record)
        finally:await worker.repository.close()
        assert effects==['controlled'] and (await repository.get(identifier))['state']=='DEAD'
        assert (await repository.get(target))['state']=='SUCCEEDED'
        attempts=await repository.attempts(identifier)
        assert len(attempts['items'])==2 and 'do not persist' not in json.dumps(attempts,default=str)
        assert (await repository.list(state='DEAD'))['items'][0]['successor_state']=='SUCCEEDED'
    finally:await repository.close()

async def test_expired_collection_does_not_contact_source_and_other_kinds_cannot_redrive(dispatch_environment):
    from platforms.shared.adapters.postgres.collection_tasks import CollectionTaskNotFound
    repository=CollectionTasks(dispatch_environment);effects=[]
    try:
        identifier=await repository.enqueue('market-background','controlled','expired-collection',{'kind':'controlled'})
        await (await repository.pool()).execute("update core.dispatch_tasks set created_at=clock_timestamp()-interval '2 hours' where dispatch_id=$1::uuid",identifier)
        async def forbidden(grant):effects.append(grant);return True
        worker,_=await kafka_delivery(dispatch_environment,'market-background',identifier,forbidden);await worker.repository.close()
        assert not effects and (await repository.get(identifier))['state']=='DEAD'
        agent=await repository.enqueue('agent','controlled','not-a-collection',{})
        with pytest.raises(CollectionTaskNotFound):await repository.redrive(agent,key='forbidden-agent-recovery',reason='should not execute a model')
    finally:await repository.close()

async def test_collection_operations_http_contract(dispatch_environment):
    from apps.api.src.main import create_app
    from apps.api.src.dependencies import get_runtime_operations
    repository=CollectionTasks(dispatch_environment)
    try:
        identifier=await repository.enqueue('market-detail','controlled','api-redrive',{'kind':'order-book','provider_id':'controlled'})
        grant=await repository.claim(identifier,'market-detail','controlled')
        await repository.finish(identifier,str(grant['lease_token']),completed=False,error='ValueError',detail={'retryable':False,'reason':'INVALID_SOURCE_CONTRACT'})
        app=create_app();app.dependency_overrides[get_runtime_operations]=lambda:SimpleNamespace(stack=SimpleNamespace(unified=True),research=SimpleNamespace(database_url=dispatch_environment))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://controlled') as client:
            assert (await client.get('/v1/runtime/collection-tasks?state=DEAD')).json()['total']==1
            assert (await client.get('/v1/runtime/collection-tasks?limit=101')).status_code==422
            path='/v1/runtime/collection-tasks/'+identifier+'/redrives'
            first=await client.post(path,json={'reason':'source fixed'},headers={'Idempotency-Key':'http-recovery-identity'})
            second=await client.post(path,json={'reason':'source fixed'},headers={'Idempotency-Key':'http-recovery-identity'})
            assert first.status_code==second.status_code==202 and first.json()==second.json()
            assert (await client.get('/v1/runtime/collection-tasks/'+identifier+'/attempts')).json()['items'][0]['outcome']=='DEAD'
    finally:await repository.close()


async def test_real_redis_circuit_exposes_remaining_cooldown(dispatch_environment):
    import os
    from uuid import uuid4
    from redis.asyncio import Redis
    from platforms.data_hub.adapters.rate_limit.redis_provider_limiter import RedisProviderLimiter
    from platforms.shared.kernel.collection_failures import diagnostic
    client=Redis.from_url(os.environ['REDIS_COORDINATION_URL'])
    limiter=RedisProviderLimiter(client,failure_threshold=1,circuit_break_seconds=60)
    provider='controlled-'+uuid4().hex
    try:
        await limiter.acquire(provider);await limiter.record_failure(provider)
        with pytest.raises(ProviderUnavailableError) as caught:await limiter.acquire(provider)
        detail=diagnostic(caught.value)
        assert detail['deferred'] and 55<=detail['retry_after_seconds']<=60
    finally:await client.aclose()

async def test_new_public_symbol_is_registered_canonically_and_legacy_row_can_ingest(dispatch_environment):
    from dataclasses import replace
    from datetime import datetime,timezone
    from platforms.data_hub.domain.instrument import Instrument,AssetClass
    from platforms.data_hub.domain.symbol_mapping import SymbolMapping
    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
    from platforms.data_hub.adapters.repositories.postgres.instrument_catalog_repository import PostgresInstrumentCatalogRepository
    from platforms.data_hub.adapters.repositories.postgres.market_ingestion_repository import PostgresMarketIngestionRepository
    from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway
    repository=CollectionTasks(dispatch_environment);catalog=PostgresInstrumentCatalogRepository(dispatch_environment)
    ingestion=PostgresMarketIngestionRepository(dispatch_environment)
    try:
        pool=await repository.pool()
        instrument=Instrument('EQUITY:CN.SSE:600777',AssetClass.EQUITY,'CN.SSE','600777','Controlled reference','CNY','SHARE')
        mapping=SymbolMapping('eastmoney_public','1.600777',instrument.instrument_id,'controlled-map',datetime(2020,1,1,tzinfo=timezone.utc))
        await catalog.upsert_public_instrument_mapping(instrument,mapping)
        assert await pool.fetchval('select count(*) from market.instruments where instrument_id=$1',instrument.instrument_id)==1
        assert await pool.fetchval('select count(*) from market.symbol_mappings where instrument_id=$1',instrument.instrument_id)==1
        # Reproduce an admitted compatibility row from before canonical registration.
        await pool.execute('delete from market.symbol_mappings where instrument_id=$1',instrument.instrument_id)
        await pool.execute('delete from market.instruments where instrument_id=$1',instrument.instrument_id)
        bars=AnalysisInputGateway._builtin_replay_bars(instrument.instrument_id,CanonicalTimeframe.D1,2)
        bars=tuple(replace(bar,source=replace(bar.source,provider_id='eastmoney_public')) for bar in bars)
        first=await ingestion.record_bars(asset_class=AssetClass.EQUITY,bars=bars)
        assert await ingestion.record_bars(asset_class=AssetClass.EQUITY,bars=bars)==first
        assert await pool.fetchval("select count(*) from core.outbox_events where event_type='market.raw.normalized.v1'")==2
        assert await pool.fetchval('select count(*) from market.ingestion_watermarks where instrument_id=$1',instrument.instrument_id)==1
        assert await pool.fetchval('select count(*) from trading.orders')==0
    finally:await repository.close();await catalog.close();await ingestion.close()
