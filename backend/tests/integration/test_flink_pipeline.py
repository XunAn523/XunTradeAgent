"""Dedicated real Kafka/Flink/ClickHouse/PostgreSQL job; no market-return claims."""
import asyncio
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
from contextlib import AsyncExitStack
from uuid import uuid4

import pytest
import pytest_asyncio

from tests.flink_pipeline_support import BACKEND,FlinkCluster,source_has_checkpointed_records,paper_api
from tests.paper_pipeline_evidence import financial_state,bars_content_hash,compare_baseline
from tests.integration.test_kafka_consumption import broker,receiver
from tests.integration.test_paper_strategy_bindings import bindings,publish
from tests.integration.test_factor_library import mined
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.events import EventEnvelope


@pytest.fixture(scope='module',autouse=True)
def pipeline_required():
    if os.getenv('XUNTRADE_TEST_PIPELINE_REQUIRED')!='1':
        pytest.skip('Requires the dedicated real Flink pipeline CI job')
    from tests.local_pipeline_guard import require_pipeline,PORTS,validate_targets
    local=require_pipeline()
    assert os.getenv('XUNTRADE_TEST_KAFKA_ISOLATED')=='1'
    assert os.getenv('XUNTRADE_TEST_KAFKA_BOOTSTRAP_SERVERS')==f'127.0.0.1:{PORTS["kafka"] if local else 19094}'
    from urllib.parse import urlsplit
    database=urlsplit(os.getenv('XUNTRADE_TEST_DATABASE_URL',''))
    assert database.hostname=='127.0.0.1' and database.port==(PORTS['postgres'] if local else 55432) and database.path.startswith('/xuntradeagent_test_')
    assert os.getenv('XUNTRADE_TEST_CLICKHOUSE_URL')==f'http://127.0.0.1:{PORTS["clickhouse"] if local else 18123}'
    if local:validate_targets(os.environ['XUNTRADE_TEST_DATABASE_URL'],os.environ['XUNTRADE_TEST_KAFKA_BOOTSTRAP_SERVERS'])
    import importlib.util
    for module in ('aiokafka','asyncpg','pyarrow','clickhouse_connect','jsonschema'):
        assert importlib.util.find_spec(module) is not None,'Missing required pipeline dependency: '+module


@pytest.fixture(scope='module')
def flink(pipeline_required):
    directory=BACKEND/'var/validation/flink-pipeline'/uuid4().hex
    directory.mkdir(parents=True)
    cluster=FlinkCluster(directory)
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.close()


@pytest_asyncio.fixture
async def pipeline_topics(broker):
    await create_topics(broker)
    return broker


async def create_topics(address):
    from aiokafka.admin import AIOKafkaAdminClient,NewTopic
    from aiokafka.errors import TopicAlreadyExistsError
    admin=AIOKafkaAdminClient(bootstrap_servers=address,request_timeout_ms=5000)
    await admin.start()
    try:
        for path in sorted((BACKEND/'proto/events').glob('*.schema.json')):
            topic=path.name.removesuffix('.schema.json')
            if topic=='event-envelope.v1':continue
            try:await admin.create_topics([NewTopic(topic,num_partitions=3,replication_factor=1)])
            except TopicAlreadyExistsError:pass
    finally:await admin.close()


async def wait_until(operation,*,seconds=60):
    async with asyncio.timeout(seconds):
        while True:
            value=await operation()
            if value:return value
            await asyncio.sleep(.1)


def raw_event(bar):
    event=EventEnvelope.create('market.raw.normalized.v1',{
        'ingestion_batch_id':str(uuid4()),'asset_class':'EQUITY','bar':bar.to_dict()},
        tenant_id=LOCAL_TENANT_ID,dedup_key='pipeline-input:'+uuid4().hex)
    return json.dumps(event.to_dict(),ensure_ascii=False).encode()


async def completed_checkpoint(cluster,job):
    result=await asyncio.to_thread(cluster.http.get,'/jobs/'+job+'/checkpoints')
    result.raise_for_status()
    value=result.json()
    return value if value['counts']['completed']>=1 else None


async def cancel_job(cluster,job):
    response=await asyncio.to_thread(cluster.http.patch,'/jobs/'+job,params={'mode':'cancel'})
    response.raise_for_status()
    async def canceled():
        response=await asyncio.to_thread(cluster.http.get,'/jobs/'+job)
        response.raise_for_status()
        return response.json()['state']=='CANCELED'
    await wait_until(canceled)


@pytest.mark.integration
@pytest.mark.kafka
async def test_real_v2_savepoint_upgrade_and_raw_quarantine(flink,pipeline_topics):
    from aiokafka import AIOKafkaProducer
    from jsonschema import Draft202012Validator,FormatChecker
    from referencing import Registry,Resource
    from tests.market_consumer_support import bar
    from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore
    first=replace(bar(),instrument_id='EQUITY:CN.SSE:600509')
    following=replace(first,open_time=first.open_time+timedelta(days=1),close_time=first.close_time+timedelta(days=1))
    group='pipeline-upgrade-'+uuid4().hex
    closed,_=await receiver(pipeline_topics,'pipeline-observer-'+uuid4().hex)
    rejected,_=await receiver(pipeline_topics,'pipeline-rejections-'+uuid4().hex,'market.raw.rejected.v1')
    producer=AIOKafkaProducer(bootstrap_servers=pipeline_topics,acks='all')
    store=ClickHouseMarketFactStore(os.environ['XUNTRADE_TEST_CLICKHOUSE_URL'],'default','test-only')
    await producer.start()
    current=None
    try:
        legacy=await asyncio.to_thread(flink.legacy_jar)
        old=await asyncio.to_thread(flink.run,legacy,group=group,legacy=True)
        current=old
        original=raw_event(first)
        await producer.send_and_wait('market.raw.normalized.v1',original)
        notification=await asyncio.wait_for(closed.getone(),30)
        assert json.loads(notification.value)['payload']['instrument_id']==first.instrument_id
        facts=await store.read_closed_bars(provider_id='parquet_replay',instrument_id=first.instrument_id,timeframe='1d',limit=10)
        assert len(facts.bars)==1 and facts.bars[0].close==first.close
        savepoint=await asyncio.to_thread(flink.stop_with_savepoint,old)
        current=None
        job=await asyncio.to_thread(flink.run,BACKEND/'jobs/flink/normalize-bars/target/normalize-bars.jar',group=group,savepoint=savepoint)
        current=job
        await producer.send_and_wait('market.raw.normalized.v1',original)
        checkpoint=await wait_until(lambda:completed_checkpoint(flink,job))
        assert checkpoint['latest']['restored']['external_path']==savepoint
        assert not any((await closed.getmany(timeout_ms=2000)).values()),'Restored revision state emitted a duplicate closed bar'
        await producer.send_and_wait('market.raw.normalized.v1',raw_event(following))
        assert json.loads((await asyncio.wait_for(closed.getone(),30)).value)['payload']['open_time']==following.open_time.isoformat()

        unsupported=json.loads(original);unsupported['payload']['bar']['price_currency']='USDT'
        conflict=json.loads(original);conflict['payload']['bar']['close']='10.2'
        inputs=[(b'{','INVALID_EVENT'),(b'\xff\xfe','INVALID_UTF8'),(None,'TOMBSTONE'),
            (original+b' {}','INVALID_EVENT'),(original.replace(b'"schema_version": 1',b'"schema_version": 4294967297'),'INVALID_EVENT'),
            (b'x'*(256*1024+1),'INPUT_TOO_LARGE'),(json.dumps(unsupported).encode(),'UNSUPPORTED_STORAGE_VALUE'),
            (json.dumps(conflict).encode(),'REVISION_CONFLICT')]
        expected={}
        for content,reason in inputs:
            await producer.send_and_wait('market.raw.normalized.v1',content,key=b'controlled-rejection-input')
            expected[(reason,hashlib.sha256(content or b'').hexdigest())]=content
        envelope=json.loads((BACKEND/'proto/events/event-envelope.v1.schema.json').read_text())
        schema=json.loads((BACKEND/'proto/events/market.raw.rejected.v1.schema.json').read_text())
        registry=Registry().with_resource('https://xuntradeagent.local/schemas/event-envelope.v1.schema.json',Resource.from_contents(envelope))
        validator=Draft202012Validator(schema,registry=registry,format_checker=FormatChecker())
        observed={}
        async with asyncio.timeout(40):
            while len(observed)<len(expected):
                event=json.loads((await rejected.getone()).value)
                validator.validate(event)
                payload=event['payload'];key=(payload['reason_code'],payload['input_sha256'])
                assert key in expected
                if payload['input_retained']:
                    import base64
                    assert base64.b64decode(payload['input_base64'])==expected[key]
                else:assert payload['input_base64'] is None
                observed[key]=event
        next_bar=replace(following,open_time=following.open_time+timedelta(days=1),close_time=following.close_time+timedelta(days=1))
        await producer.send_and_wait('market.raw.normalized.v1',raw_event(next_bar))
        assert json.loads((await asyncio.wait_for(closed.getone(),30)).value)['payload']['open_time']==next_bar.open_time.isoformat()
        facts=await store.read_closed_bars(provider_id='parquet_replay',instrument_id=first.instrument_id,timeframe='1d',limit=10)
        assert len(facts.bars)==3 and facts.bars[0].close==first.close
        (flink.directory/'upgrade-and-quarantine.json').write_text(json.dumps({
            'legacy_commit':'6faf29c0461d16f7eeefa4b609c735347be16317','savepoint':savepoint,
            'restored':checkpoint['latest']['restored'],'reasons':sorted(key[0] for key in observed),
            'closed_bars':len(facts.bars),'duplicate_notifications':0},indent=2))
    finally:
        if current:await cancel_job(flink,current)
        await producer.stop();await closed.stop();await rejected.stop();await store.close()


async def run_paper_case(flink,pipeline_topics,bindings,mined,f1_fixture,fresh_database_url,monkeypatch,*,directory,clickhouse_url,fault_mode=None,services=None):
    from apps.operations_service.bootstrap import RuntimeOperations
    from apps.operations_service.kafka_observation import observe_kafka
    from platforms.data_hub.adapters.repositories.postgres.market_ingestion_repository import PostgresMarketIngestionRepository
    from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore
    from platforms.data_hub.domain.instrument import AssetClass
    from scripts.worker_runtime import WorkerLauncher,runtime_plan,settings_hash
    from platforms.trading_hub.domain.execution_contracts import execution_hash
    directory.mkdir(parents=True,exist_ok=True)
    b=bindings
    library,_,_,study,publication=mined
    await library.publish(publication,'pipeline-fixed-factor-publication')
    new_publication=None
    if fault_mode=='new-factor-revision':
        from tests.paper_pipeline_policy_faults import prepare_independent_revision
        new_publication=await prepare_independent_revision(mined,f1_fixture,b.connection)
    b.authoring._factor_library=library;b.service.factor_library=library
    source=b.source.replace('inputs={"ema_fast": 6, "ema_slow": 20}',
        'inputs='+repr({'factors':{'momentum':{'factor_id':str(publication.factor_id),'revision':publication.revision}}})).replace(
        'ctx.close > ctx.ema(20)','ctx.factor("momentum") > -100000').replace('ctx.close < ctx.ema(20)','False').replace(
        'time_in_force="DAY"','time_in_force="GTC"')
    strategy=await publish(b.authoring,source)
    binding=(await b.service.enable(strategy,1,b.seed,key='pipeline-fixed-factor-binding'))['binding']
    bars=[];day=f1_fixture.bars[-1].open_time
    while len(bars)<4:
        day+=timedelta(days=1)
        if day.weekday()<5:
            bars.append(replace(f1_fixture.bars[-1],open_time=day,close_time=day+timedelta(hours=5,minutes=30),
                open=Decimal('20'),high=Decimal('20.1'),low=Decimal('19.9'),close=Decimal('20'),
                volume=Decimal('2000') if len(bars)==1 else Decimal('1000000')))
    await b.connection.executemany("""insert into market.market_calendar_sessions(calendar_id,calendar_version,trading_date,
        session_no,open_at,close_at,is_trading_day) values('CONTROLLED_F1','v1',$1,1,$2,$3,true)""",
        [(bar.open_time.date(),bar.open_time,bar.close_time) for bar in bars])
    # Explicit fixture clock only; production approval/acceptance remains database time.
    await b.connection.execute('update strategy.paper_execution_bindings set effective_from=$2 where binding_id=$1::uuid',
        binding['binding_id'],f1_fixture.bars[-1].close_time)
    group='pipeline-paper-'+uuid4().hex
    normalizer='pipeline-normalizer-'+uuid4().hex
    job=await asyncio.to_thread(flink.run,BACKEND/'jobs/flink/normalize-bars/target/normalize-bars.jar',group=normalizer,
        bootstrap=pipeline_topics,clickhouse_url=clickhouse_url)
    async def caught_up():
        from aiokafka.errors import KafkaError
        try:rows=await observe_kafka(pipeline_topics,[('flink-normalizer',normalizer,'market.raw.normalized.v1')])
        except KafkaError as error:
            (directory/'source-checkpoint-observation.json').write_text(json.dumps({'state':'UNAVAILABLE','error_class':type(error).__name__}))
            return False
        (directory/'source-checkpoint-observation.json').write_text(json.dumps(rows,indent=2))
        return source_has_checkpointed_records(rows[0])
    try:
        await wait_until(caught_up)
        # Initialize only this new random group, before the production subscriber starts.
        initialization,partitions=await receiver(pipeline_topics,group)
        try:await initialization.commit({key:await initialization.position(key) for key in partitions})
        finally:await initialization.stop()
    except BaseException:
        await cancel_job(flink,job)
        raise
    environment={'DATABASE_URL':fresh_database_url,'MVP_RESEARCH_BACKEND':'postgres','STRATEGY_STATE_BACKEND':'postgres',
        'TRADING_STATE_BACKEND':'postgres','PAPER_STRATEGY_ROUTING_ENABLED':'1','FACTOR_MINING_ENABLED':'1',
        'CONSUMER_REPLAY_ENABLED':'1','MARKET_INGESTION_BACKEND':'postgres','MARKET_FACT_STORE':'clickhouse',
        'MARKET_CACHE_BACKEND':'memory','ARTIFACT_STORE':'filesystem','ARTIFACT_LOCAL_DIR':str(f1_fixture.root),
        'KAFKA_BOOTSTRAP_SERVERS':pipeline_topics,'PAPER_MATCHING_GROUP_ID':group,'FLINK_NORMALIZER_GROUP_ID':normalizer,
        'CLICKHOUSE_URL':clickhouse_url,'CLICKHOUSE_USER':'default','CLICKHOUSE_PASSWORD':'test-only',
        'FLINK_REST_URL':flink.url,'OUTBOX_POLL_SECONDS':'0.05','XUNTRADE_LOAD_LOCAL_CONFIG':'0'}
    if fault_mode:environment['OUTBOX_LEASE_SECONDS']='1'
    if fault_mode=='invalid-notifications':environment['PAPER_FACT_MAX_ATTEMPTS']='1'
    if fault_mode=='kafka-outage':environment['OUTBOX_SEND_TIMEOUT_SECONDS']='1'
    for key,value in environment.items():monkeypatch.setenv(key,value)
    plan=runtime_plan()
    assert len(plan['workers'])==5 and plan['mode']=='PAPER'
    launcher=WorkerLauncher(BACKEND,directory=directory/('paper-workers-'+group))
    health=RuntimeOperations(cache_seconds=0)
    ingestion=PostgresMarketIngestionRepository(fresh_database_url)
    facts=ClickHouseMarketFactStore(clickhouse_url,'default','test-only')
    cleanup=AsyncExitStack()
    cleanup.push_async_callback(cancel_job,flink,job)
    cleanup.push_async_callback(facts.close)
    cleanup.push_async_callback(ingestion.close)
    cleanup.push_async_callback(health.close)
    started=[]
    fault=None
    try:
        for row in plan['workers']:
            started.append(row)
            cleanup.push_async_callback(asyncio.to_thread,launcher.stop,row['component'],row['module'])
            await asyncio.to_thread(launcher.start,row['component'],row['module'],settings_hash())
        async def ready():
            state=await health.status()
            (directory/'paper-readiness-observations.json').write_text(json.dumps(state,indent=2))
            return state if state['status']=='ready' else None
        initial=await wait_until(ready,seconds=40)
        assert all(row['state']=='READY' for row in initial['workers'] if row['required'])
        api=await cleanup.enter_async_context(paper_api(directory))
        async def http_ready(expected_decisions=None):
            response=await api.get('/readyz')
            result=response.json()
            return result if response.status_code==200 and result['status']=='ready' and (
                expected_decisions is None or result['queues']['strategies']['decisions_24h']==expected_decisions) else None
        api_initial=await wait_until(http_ready,seconds=40)
        await ingestion.record_bars(asset_class=AssetClass.EQUITY,bars=tuple(f1_fixture.bars))
        async def seed_processed():
            return await b.connection.fetchval('select count(*) from trading.paper_market_bars')==300
        await wait_until(seed_processed,seconds=120)
        assert await b.connection.fetchval('select count(*) from strategy.paper_signal_runs')==0
        paused=fault_mode in {'paused-strategy','paused-binding'}
        expected_signals=3 if paused else 4
        expected_quarantine=3 if fault_mode=='invalid-notifications' else 0
        if fault_mode:
            from tests.paper_pipeline_faults import PaperPipelineFault
            from tests.paper_pipeline_policy_faults import PaperPolicyFault
            from tests.paper_pipeline_outages import PaperDependencyOutage
            context={'connection':b.connection,'database':fresh_database_url,'broker':pipeline_topics,
                'directory':directory,'launcher':launcher,'plan':plan,'bars':bars,'cleanup':cleanup,'facts':facts}
            if fault_mode in PaperPipelineFault.MODES:fault=PaperPipelineFault(fault_mode,**context)
            elif fault_mode in PaperDependencyOutage.MODES:
                fault=PaperDependencyOutage(fault_mode,**context,services=services,api=api)
            else:fault=PaperPolicyFault(fault_mode,**context,seed_bars=f1_fixture.bars,binding=binding,authoring=b.authoring,
                bindings=b.service,library=library,new_publication=new_publication)
        for index,bar in enumerate(bars):
            if fault:await fault.before_bar(index)
            await ingestion.record_bars(asset_class=AssetClass.EQUITY,bars=(bar,))
            if fault:await fault.after_ingested(index)
            async def signaled():
                count=index+1-(1 if paused and index>=1 else 0)
                return (await b.connection.fetchval('select count(*) from trading.paper_market_bars')==301+index
                    and await b.connection.fetchval('select count(*) from strategy.paper_signal_runs')==count)
            await wait_until(signaled,seconds=40)
            if fault:await fault.after_bar(index)
            await b.connection.execute("""update trading.orders o set submitted_at=(i.quote_snapshot->>'observed_at')::timestamptz
                from trading.order_intents i where i.order_intent_id=o.order_intent_id and i.source_type='STRATEGY'""")
        assert await b.connection.fetchval('select net_quantity from trading.positions')==9900
        cash=await b.connection.fetchval('select available_cash from trading.account_balances')
        assert cash==Decimal('801832.97')
        assert await b.connection.fetchval('select sum(amount) from trading.cash_ledger_entries')==cash
        assert await b.connection.fetchval('select count(*) from trading.orders')==2
        assert await b.connection.fetchval('select count(*) from trading.fills')==3
        assert await b.connection.fetchval('select count(*) from trading.paper_fill_observations')==3
        assert await b.connection.fetchval('select count(*) from factor.mining_runs')==(2 if new_publication else 1)
        signals=await b.connection.fetch('select * from strategy.paper_signal_runs order by open_time')
        snapshot_content=[]
        from platforms.data_hub.domain.data_use import DataUse
        for row in signals:
            index=next(index for index,bar in enumerate(bars) if bar.open_time==row['open_time'])
            if fault_mode=='revoked-research' and index==1:
                assert row['state']=='BLOCKED' and json.loads(row['result_json'])['reason']=='SOURCE_USE_DENIED'
                continue
            assert row['state']=='SUCCEEDED'
            assert execution_hash(json.loads(row['input_json']))==row['input_hash']
            assert execution_hash(json.loads(row['result_json']))==row['result_hash']
            comparison=await library.evaluate(str(publication.factor_id),publication.revision,snapshot_id=str(row['dataset_snapshot_id']))
            assert json.loads(row['input_json'])['factor_context']['momentum']==comparison['values'][-1]
            _,materialized=await f1_fixture.snapshots.read_rows(str(row['dataset_snapshot_id']),DataUse.PAPER)
            content_hash=bars_content_hash(materialized)
            assert content_hash==bars_content_hash([bar.to_dict() for bar in (*f1_fixture.bars,*bars[:index+1])])
            snapshot_content.append(content_hash)
        read=await facts.read_closed_bars(provider_id='parquet_replay',instrument_id=bars[0].instrument_id,timeframe='1d',limit=1000)
        assert len(read.bars)==304
        final=await wait_until(ready)
        assert final['queues']['consumption']['unresolved_quarantine']==expected_quarantine
        assert final['queues']['strategies']['decisions_24h']==expected_signals
        api_final=await wait_until(lambda:http_ready(expected_signals))
        api_orders=await api.get('/v1/trading/orders',params={'connection_id':'paper_local','account_binding_id':'paper_default'})
        api_signals=await api.get('/v1/paper-strategies/'+binding['binding_id']+'/signals',params={'limit':20,'offset':0})
        assert api_orders.status_code==api_signals.status_code==200
        assert len(api_orders.json()['orders'])==2 and len(api_signals.json()['signals'])==expected_signals
        (directory/'paper-api-observations.json').write_text(json.dumps({
            'initial_readiness':api_initial,'final_readiness':api_final,'orders':2,'signals':expected_signals},indent=2))
        await wait_until(caught_up)
        async def paper_caught_up():
            rows=await observe_kafka(pipeline_topics,[('paper-matching',group,'market.bar.closed.v1')])
            (directory/'paper-offset-observation.json').write_text(json.dumps(rows,indent=2))
            return source_has_checkpointed_records(rows[0])
        await wait_until(paper_caught_up)
        checkpoint=await wait_until(lambda:completed_checkpoint(flink,job))
        financial=await financial_state(b.connection)
        factor,proof=await library.load_reference(str(publication.factor_id),publication.revision)
        assert proof['snapshot_hash']==f1_fixture.snapshot['snapshot_hash']
        canonical=(await b.authoring.get(strategy))['revisions'][0]['canonical_definition']
        canonical=json.loads(json.dumps(canonical))
        definition=factor['execution_definition']
        if isinstance(definition,str):definition=json.loads(definition)
        economic_input={'bars':[bar.to_dict() for bar in (*f1_fixture.bars,*bars)],'factor_definition':definition,
            'formula_hash':factor['formula_hash'],'factor_revision':publication.revision,'strategy':canonical,
            'execution_config':financial['orders'][0]['execution_config'],'account':'paper_default'}
        record={
            'economic_input':economic_input,'input_hash':execution_hash(economic_input),
            'financial_state':financial,'financial_hash':execution_hash(financial)}
        (directory/'paper-financial-baseline.json').write_text(json.dumps(record,indent=2))
        golden=json.loads((BACKEND/'tests/fixtures/paper-normal-baseline-v1.json').read_text())
        comparison=compare_baseline(record,golden)
        (directory/'paper-baseline-comparison.json').write_text(json.dumps({**comparison,'materialized_snapshot_hashes':snapshot_content},indent=2))
        (directory/'paper-baseline.json').write_text(json.dumps({
            'input_kind':'CONTROLLED_F1_FIXTURE','seed_bars':300,'decision_bars':4,'facts':304,
            'factor_run_id':study['run_id'],'factor_id':str(publication.factor_id),'factor_revision':publication.revision,
            'orders':2,'fills':3,'net_quantity':9900,'cash':str(cash),'cash_ledger':str(cash),
            'checkpoints_completed':checkpoint['counts']['completed'],'initial_readiness':initial,'final_readiness':final},indent=2))
    finally:
        restore_error=None
        if fault is not None and hasattr(fault,'restore'):
            try:await fault.restore()
            except Exception as error:restore_error=type(error).__name__
        try:
            async with asyncio.timeout(5):
                evidence={
                    'delivery_counts':[dict(row) for row in await b.connection.fetch('select state,reason,count(*) from core.consumer_deliveries group by state,reason')],
                    'recent_deliveries':[dict(row) for row in await b.connection.fetch('select state,reason,failure_reason,retry_attempt_count,reference_json from core.consumer_deliveries order by first_seen_at desc limit 12')],
                    'outbox_counts':[dict(row) for row in await b.connection.fetch('select event_type,publish_status,count(*) from core.outbox_events group by event_type,publish_status')],
                    'signals':[dict(row) for row in await b.connection.fetch('select state,result_json from strategy.paper_signal_runs order by open_time')],
                    'paper_bars':await b.connection.fetchval('select count(*) from trading.paper_market_bars'),
                    'orders':await b.connection.fetchval('select count(*) from trading.orders'),
                    'fills':await b.connection.fetchval('select count(*) from trading.fills'),
                }
        except Exception as error:evidence={'evidence_error_class':type(error).__name__}
        if restore_error:evidence['restore_error_class']=restore_error
        (directory/'paper-database-observations.json').write_text(json.dumps(evidence,default=str,indent=2))
        await cleanup.aclose()


@pytest.mark.integration
@pytest.mark.kafka
@pytest.mark.parametrize('f1_fixture',['EQUITY:CN.SSE:600518'],indirect=True)
@pytest.mark.parametrize('case',['baseline','fresh-owned-market-services','claim-before-send','ack-before-mark','stale-publisher',
    'commit-before-ack','projection-late','before-financial-commit','duplicate-dispatch',
    'invalid-notifications','paused-strategy','paused-binding','revoked-research','new-factor-revision',
    'kafka-outage','clickhouse-outage','postgres-outage'])
async def test_real_outbox_flink_facts_fixed_factor_and_independent_paper_workers(
        flink,pipeline_topics,bindings,mined,f1_fixture,fresh_database_url,monkeypatch,case):
    from tests.pipeline_market_services import IsolatedMarketServices
    services=None
    directory=flink.directory/case
    try:
        if case!='baseline':
            directory.mkdir(parents=True)
            services=IsolatedMarketServices(directory)
            await asyncio.to_thread(services.start)
            await services.ready()
            await asyncio.to_thread(services.migrate)
            await create_topics(services.bootstrap)
        await run_paper_case(flink,services.bootstrap if services else pipeline_topics,bindings,mined,f1_fixture,
            fresh_database_url,monkeypatch,directory=directory,
            clickhouse_url=services.clickhouse_url if services else os.environ['XUNTRADE_TEST_CLICKHOUSE_URL'],
            fault_mode=case if case not in {'baseline','fresh-owned-market-services'} else None,services=services)
    finally:
        if services:await asyncio.to_thread(services.close)
