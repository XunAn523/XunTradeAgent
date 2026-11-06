import asyncio
import json
from uuid import uuid4

import httpx
import pytest

from apps.api.src.main import create_app
from apps.operations_service.metrics import runtime_metrics
from platforms.shared.adapters.postgres.runtime_status_repository import RuntimeStatusRepository
from platforms.trading_hub.domain.execution_contracts import execution_hash
from tests.integration.test_paper_strategy_routing import routing,incoming
from tests.integration.test_paper_strategy_bindings import bindings
from tests.integration.test_kafka_consumption import broker,receiver


@pytest.mark.integration
async def test_signal_http_summaries_details_and_history_remain_readable_after_revocation(routing,fresh_database_url,monkeypatch):
    r=routing
    completed=await r.processor.process(incoming(r.bars[0]))
    signal=completed['result']['strategy_signal']
    for key,value in {'DATABASE_URL':fresh_database_url,'MVP_RESEARCH_BACKEND':'postgres','STRATEGY_STATE_BACKEND':'postgres',
            'TRADING_STATE_BACKEND':'postgres','PAPER_STRATEGY_ROUTING_ENABLED':'1','ARTIFACT_LOCAL_DIR':str(r.service.snapshots._artifact_store._root)}.items():
        monkeypatch.setenv(key,value)
    app=create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as client:
            assert (await client.get('/v1/paper-strategies/capabilities')).json()['enabled']
            binding=(await client.get('/v1/paper-strategies/'+r.binding['binding_id'])).json()['binding']
            assert binding['seed_snapshot_id']==r.seed and binding['strategy_revision']==2
            assert (await client.get('/v1/paper-strategies/'+str(uuid4()))).status_code==404
            listed=(await client.get('/v1/paper-strategies/'+r.binding['binding_id']+'/signals?limit=1')).json()
            assert listed['total']==1 and len(listed['signals'])==1
            assert 'input' not in listed['signals'][0] and 'result' not in listed['signals'][0]
            detail=(await client.get('/v1/paper-strategies/signals/'+signal['signal_id'])).json()['signal']
            assert detail['order_id']==signal['order_id']
            assert execution_hash(detail['input'])==detail['input_hash'] and execution_hash(detail['result'])==detail['result_hash']
            assert (await client.get('/v1/paper-strategies/'+r.binding['binding_id']+'/signals?offset=1')).json()['signals']==[]
            assert (await client.get('/v1/paper-strategies/'+str(uuid4())+'/signals')).status_code==404
            await r.service.set_state(r.binding['binding_id'],'PAUSED',key='pause-before-historical-query')
            await r.connection.execute("update market.data_profiles set allow_paper=false,allow_research=false where provider_id='parquet_replay'")
            app.state.strategy_authoring_services.paper_bindings.enabled=False
            assert (await client.get('/v1/paper-strategies/signals/'+signal['signal_id'])).json()['signal']==detail
            foreign=str(uuid4())
            await r.connection.execute("insert into core.tenants(tenant_id,code,name) values($1::uuid,$2,'controlled other tenant')",foreign,'observations-'+foreign)
            await r.connection.execute('update strategy.paper_signal_runs set tenant_id=$1::uuid where signal_id=$2::uuid',foreign,signal['signal_id'])
            assert (await client.get('/v1/paper-strategies/signals/'+signal['signal_id'])).status_code==404
            assert (await client.get('/v1/paper-strategies/'+r.binding['binding_id']+'/signals')).json()['total']==0


@pytest.mark.integration
async def test_fill_observations_and_decision_statistics_do_not_invent_missing_latency(routing,fresh_database_url):
    r=routing
    repository=RuntimeStatusRepository(fresh_database_url,r.repository.consumer_name)
    try:
        before=(await repository.snapshot())['strategies']
        assert before['measured_fills']==0 and before['fill_latency_p95_seconds'] is None
        for index,bar in enumerate(r.bars):
            assert (await r.processor.process(incoming(bar,index)))['state']=='SUCCEEDED'
            await r.stamp()
        snapshot=await repository.snapshot()
        values=snapshot['strategies']
        assert values['decisions_24h']==4 and values['routed_orders_24h']==2 and values['succeeded_24h']==4
        assert values['measured_fills']==3 and values['fill_latency_p95_seconds']>0
        assert snapshot['consumption']['processing_latency_p95_seconds']>0
        assert await r.connection.fetchval('select count(*) from trading.paper_fill_observations')==3
        exported=runtime_metrics({'dependencies':[],'workers':[],'queues':{name:snapshot[name] for name in ('outbox','consumption','replays','strategies')},'streams':None}).decode()
        assert 'xuntrade_runtime_strategies_count{state="measured_fills"} 3.0' in exported
        assert 'xuntrade_runtime_strategies_fill_latency_p95_seconds' in exported
    finally:await repository.close()


@pytest.mark.integration
@pytest.mark.kafka
async def test_real_kafka_lag_observation_never_joins_or_moves_the_owned_group(broker):
    from aiokafka import AIOKafkaProducer
    from apps.operations_service.kafka_observation import observe_kafka
    group='xun-validation-'+uuid4().hex
    consumer,keys=await receiver(broker,group)
    producer=AIOKafkaProducer(bootstrap_servers=broker,acks='all')
    await producer.start()
    groups=[('paper-matching',group,'market.bar.closed.v1')]
    try:
        unknown=(await observe_kafka(broker,groups))[0]
        assert unknown['state']=='UNINITIALIZED' and unknown['lag_records'] is None
        assert all(value is None for value in [await consumer.committed(key) for key in keys])
        ends=await consumer.end_offsets(keys)
        for _ in range(3):await producer.send_and_wait('market.bar.closed.v1',b'controlled observation-only bytes',partition=0)
        commits={key:ends[key] for key in keys};commits[keys[0]]+=1
        await consumer.commit(commits)
        async with asyncio.timeout(5):known=(await observe_kafka(broker,groups))[0]
        assert known['state']=='KNOWN' and known['lag_records']==2
        assert {key:await consumer.committed(key) for key in keys}==commits
        await consumer.commit({keys[0]:ends[keys[0]]+99})
        out_of_range=(await observe_kafka(broker,groups))[0]
        assert out_of_range['state']=='OUT_OF_RANGE' and out_of_range['lag_records'] is None
        assert await consumer.committed(keys[0])==ends[keys[0]]+99
    finally:await producer.stop();await consumer.stop()
