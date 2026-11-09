"""CI-only hard exits at durable publication/consumption boundaries."""
import asyncio
from datetime import datetime
import json
import os
from pathlib import Path
from urllib.parse import urlsplit

from tests.flink_pipeline_support import BACKEND


MARKER_ROOT=BACKEND/'var/validation/flink-pipeline'
EXIT_CODE=73


def configuration():
    from tests.local_pipeline_guard import local_manifest,validate_targets,ROOT
    local=local_manifest()
    if (not local and (os.getenv('GITHUB_ACTIONS')!='true' or os.getenv('XUNTRADE_TEST_PIPELINE_REQUIRED')!='1'
            or os.getenv('XUNTRADE_TEST_KAFKA_ISOLATED')!='1')):
        raise RuntimeError('Fault injection requires the dedicated isolated CI job')
    database=os.getenv('DATABASE_URL','');parsed=urlsplit(database)
    if local:validate_targets(database,os.getenv('KAFKA_BOOTSTRAP_SERVERS',''))
    if not local and (parsed.hostname!='127.0.0.1' or parsed.port!=55432 or not parsed.path.startswith('/xuntradeagent_test_')):
        raise RuntimeError('Fault injection requires an isolated test database')
    if not local and os.getenv('KAFKA_BOOTSTRAP_SERVERS') not in {'127.0.0.1:19094','127.0.0.1:19096'}:
        raise RuntimeError('Fault injection requires an isolated test broker')
    marker=Path(os.getenv('XUNTRADE_TEST_FAULT_MARKER','')).resolve()
    if not marker.is_relative_to(MARKER_ROOT.resolve()):raise RuntimeError('Fault marker must stay in the owned evidence directory')
    target=os.getenv('XUNTRADE_TEST_FAULT_BAR','')
    if datetime.fromisoformat(target).tzinfo is None:raise RuntimeError('Fault target requires an explicit event-time timezone')
    mode=os.getenv('XUNTRADE_TEST_FAULT_MODE','')
    if mode not in {'claim-before-send','ack-before-mark','commit-before-ack'}:raise RuntimeError('Unknown fault boundary')
    return {'database':database,'marker':marker,'target':target,'mode':mode}


def write_marker(path,**evidence):
    allowed={'point','event_id','topic','partition','offset','claimed_count','delivery_id'}
    if set(evidence)-allowed:raise ValueError('Fault evidence contains an unsupported field')
    path.parent.mkdir(parents=True,exist_ok=True)
    descriptor=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(descriptor,'w',encoding='utf-8') as stream:
        json.dump(evidence,stream);stream.flush();os.fsync(stream.fileno())


async def run():
    config=configuration()
    if config['mode']=='claim-before-send':
        from platforms.shared.adapters.postgres.outbox_repository import PostgresOutboxRepository
        repository=PostgresOutboxRepository(config['database'])
        events=await repository.lease_batch(worker_id='controlled-hard-exit-before-send',limit=100,lease_seconds=1)
        target=next((event for event in events if event.event_type=='market.raw.normalized.v1'
            and event.payload.get('bar',{}).get('open_time')==config['target']),None)
        if target is None:raise RuntimeError('Target raw bar was not claimable')
        write_marker(config['marker'],point='OUTBOX_LEASED_BEFORE_SEND',event_id=target.event_id,claimed_count=len(events))
        os._exit(EXIT_CODE)

    if config['mode']=='ack-before-mark':
        from aiokafka import AIOKafkaProducer
        from apps.outbox_publisher.main import _run
        original=AIOKafkaProducer.send_and_wait
        async def acknowledged(self,topic,*args,**kwargs):
            result=await original(self,topic,*args,**kwargs)
            value=kwargs.get('value')
            if topic=='market.raw.normalized.v1' and isinstance(value,dict) and value.get('payload',{}).get('bar',{}).get('open_time')==config['target']:
                write_marker(config['marker'],point='KAFKA_ACK_BEFORE_OUTBOX_MARK',event_id=value['event_id'],
                    topic=topic,partition=result.partition,offset=result.offset)
                os._exit(EXIT_CODE)
            return result
        AIOKafkaProducer.send_and_wait=acknowledged
        await _run(False)
    else:
        import asyncpg
        from aiokafka import AIOKafkaConsumer
        from apps.trading_service.paper_matching_worker import main
        original=AIOKafkaConsumer.commit
        async def committed(self,*args,**kwargs):
            connection=await asyncpg.connect(config['database'],timeout=1,command_timeout=1)
            try:
                delivery=await connection.fetchrow("""select delivery_id,topic,kafka_partition,kafka_offset
                    from core.consumer_deliveries where consumer_name=$1 and state='SUCCEEDED'
                    and reference_json->>'open_time'=$2 order by completed_at desc limit 1""",
                    os.environ['PAPER_MATCHING_GROUP_ID'],config['target'])
            finally:await connection.close()
            if delivery:
                write_marker(config['marker'],point='PAPER_COMMIT_BEFORE_KAFKA_ACK',delivery_id=str(delivery['delivery_id']),
                    topic=delivery['topic'],partition=delivery['kafka_partition'],offset=delivery['kafka_offset'])
                os._exit(EXIT_CODE)
            return await original(self,*args,**kwargs)
        AIOKafkaConsumer.commit=committed
        await main()


if __name__=='__main__':
    try:asyncio.run(run())
    except Exception as error:
        print(json.dumps({'error_class':type(error).__name__}))
        raise SystemExit(2)
