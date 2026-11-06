"""Actual hard-exit driver over isolated PostgreSQL/Kafka, before full Flink cases."""
import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

import pytest

from apps.outbox_publisher.main import KafkaOutboxPublisher,PublisherSettings
from platforms.shared.adapters.postgres.outbox_repository import PostgresOutboxRepository
from tests.browser_runtime import stop
from tests.flink_pipeline_support import BACKEND
from tests.integration.test_kafka_consumption import broker,receiver
from tests.integration.test_ordered_market_publication import append


@pytest.mark.integration
@pytest.mark.kafka
@pytest.mark.parametrize('mode',['claim-before-send','ack-before-mark'])
async def test_fault_driver_exits_after_a_real_committed_lease_or_broker_ack(fresh_database_url,broker,mode):
    import asyncpg
    connection=await asyncpg.connect(fresh_database_url)
    repository=PostgresOutboxRepository(fresh_database_url)
    observer,_=await receiver(broker,'fault-boundary-observer-'+uuid4().hex,'market.raw.normalized.v1')
    publisher=KafkaOutboxPublisher(PublisherSettings(fresh_database_url,broker,lease_seconds=1))
    directory=BACKEND/'var/validation/flink-pipeline'/('local-boundary-'+uuid4().hex)
    directory.mkdir(parents=True)
    process=None
    try:
        event=await append(repository,0)
        marker=directory/'marker.json'
        environment={**os.environ,'GITHUB_ACTIONS':'true','XUNTRADE_TEST_PIPELINE_REQUIRED':'1',
            'XUNTRADE_TEST_KAFKA_ISOLATED':'1','DATABASE_URL':fresh_database_url,'KAFKA_BOOTSTRAP_SERVERS':broker,
            'OUTBOX_LEASE_SECONDS':'1','XUNTRADE_TEST_FAULT_MODE':mode,'XUNTRADE_TEST_FAULT_MARKER':str(marker),
            'XUNTRADE_TEST_FAULT_BAR':event.payload['bar']['open_time'],'XUNTRADE_LOAD_LOCAL_CONFIG':'0'}
        flags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0
        with (directory/'driver.log').open('wb') as output:
            process=subprocess.Popen([sys.executable,'-m','tests.pipeline_fault_worker'],cwd=BACKEND,env=environment,
                stdout=output,stderr=output,stdin=subprocess.DEVNULL,creationflags=flags,start_new_session=os.name!='nt')
            assert await asyncio.to_thread(process.wait,15)==73
        evidence=json.loads(marker.read_text())
        assert evidence['event_id']==event.event_id and 'lease_token' not in evidence
        assert await connection.fetchval('select publish_status from core.outbox_events where event_id=$1::uuid',event.event_id)=='LEASED'
        rows=await observer.getmany(timeout_ms=500)
        received=[row for batch in rows.values() for row in batch if json.loads(row.value)['event_id']==event.event_id]
        if mode=='claim-before-send':
            assert evidence['point']=='OUTBOX_LEASED_BEFORE_SEND' and not received
        else:
            assert evidence['point']=='KAFKA_ACK_BEFORE_OUTBOX_MARK' and len(received)==1
            assert received[0].partition==evidence['partition'] and received[0].offset==evidence['offset']
        async with asyncio.timeout(5):
            while not await connection.fetchval('select lease_until<=clock_timestamp() from core.outbox_events where event_id=$1::uuid',event.event_id):
                await asyncio.sleep(.02)
        await publisher.start()
        assert await publisher.publish_once()==1
        again=await asyncio.wait_for(observer.getone(),10)
        assert json.loads(again.value)['event_id']==event.event_id
        if received:assert again.value==received[0].value
        assert await connection.fetchval('select publish_status from core.outbox_events where event_id=$1::uuid',event.event_id)=='PUBLISHED'
    finally:
        if process:await asyncio.to_thread(stop,process)
        await publisher.close();await observer.stop();await repository.close();await connection.close()
