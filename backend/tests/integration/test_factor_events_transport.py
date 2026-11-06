"""Real registered mining, compatibility calculation, PG outbox and Kafka transport."""
import asyncio
import json
from uuid import uuid4
from unittest.mock import AsyncMock

import pytest

from apps.outbox_publisher.main import KafkaOutboxPublisher,PublisherSettings
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
from platforms.factor_hub.application.postgres_research_service import PostgresResearchService
from platforms.factor_hub.application.mvp_research_service import ResearchEngineUnavailableError
from tests.integration.test_factor_library import mined
from tests.integration.test_kafka_consumption import broker


@pytest.mark.integration
@pytest.mark.kafka
async def test_actual_factor_notifications_match_schema_and_legacy_cannot_publish(fresh_database_url,f1_fixture,mined,broker,monkeypatch):
    from aiokafka import AIOKafkaConsumer
    from aiokafka.admin import AIOKafkaAdminClient,NewTopic
    from aiokafka.errors import TopicAlreadyExistsError
    from aiokafka.structs import TopicPartition
    from tests.contract.test_factor_event_contracts import validate
    library,_,_,run,publication=mined
    await library.publish(publication,'transport-publication')
    await library.revoke(str(publication.factor_id),publication.revision,reason='transport review',key='transport-revocation')
    legacy=PostgresResearchService(None,None,database_url=fresh_database_url,artifact_store=f1_fixture.store,snapshots=f1_fixture.snapshots)
    publisher=KafkaOutboxPublisher(PublisherSettings(fresh_database_url,broker,batch_size=20))
    consumer=AIOKafkaConsumer(bootstrap_servers=broker,group_id='xun-validation-'+uuid4().hex,enable_auto_commit=False)
    admin=AIOKafkaAdminClient(bootstrap_servers=broker)
    types=('factor.mining.completed.v1','factor.revision.published.v1','factor.revision.revoked.v1','factor.run.completed.v1')
    try:
        baseline=await legacy.create_factor_run('parquet_replay',f1_fixture.bars[0].instrument_id,CanonicalTimeframe.D1,300,idempotency_key='legacy-transport')
        assert baseline['candidates'] and all(item['state']=='DRAFT' and item['validation_origin']=='LEGACY' and item['validation_state']=='NOT_RUN' for item in baseline['candidates'])
        with pytest.raises(MiningConflict):
            await legacy.publish_factor(baseline['candidates'][0]['factor_id'])
        pool=await library.repository.pool()
        assert await pool.fetchval("select count(*) from factor.factor_revisions where validation_origin='LEGACY' and validation_state='PASSED'")==0
        assert await pool.fetchval("select count(*) from factor.factor_validation_reports where report_scope='LEGACY' and passed")==0
        finalizer=AsyncMock(side_effect=AssertionError('historical GET must not finalize'))
        monkeypatch.setattr(legacy,'_finalize_alpha_run_if_ready',finalizer)
        assert await legacy.get_run(baseline['run_id'])==baseline
        finalizer.assert_not_awaited()
        with pytest.raises(ResearchEngineUnavailableError,match='NOT_ENABLED'):
            await legacy.create_factor_run('parquet_replay',f1_fixture.bars[0].instrument_id,CanonicalTimeframe.D1,300,
                engine_id='alpha_master_rl_v1',idempotency_key='disabled-alpha-new-request')
        await admin.start()
        for name in types:
            try:
                await admin.create_topics([NewTopic(name,num_partitions=3,replication_factor=1)])
            except TopicAlreadyExistsError:
                pass
        await consumer.start()
        partitions=[TopicPartition(name,index) for name in types for index in range(3)]
        consumer.assign(partitions)
        await consumer.seek_to_end(*partitions)
        await publisher.start()
        published_count=await publisher.publish_once()
        assert published_count>=len(types)
        seen={}
        async def receive():
            while len(seen)<4:
                message=await consumer.getone()
                event=json.loads(message.value)
                validate(event)
                assert event['event_type']==message.topic
                seen[event['event_type']]=event
        await asyncio.wait_for(receive(),timeout=15)
        assert set(seen)==set(types)
        assert seen['factor.revision.published.v1']['payload']['validation_report_id']==str(publication.validation_report_id)
        assert seen['factor.mining.completed.v1']['payload']['run_id']==run['run_id']
        assert seen['factor.run.completed.v1']['payload']['factor_run_id']==baseline['run_id']
        assert await pool.fetchval("select count(*) from core.outbox_events where publish_status='PUBLISHED' and event_type=any($1::text[])",list(types))==4
        assert await pool.fetchval("select count(*) from core.outbox_events where publish_status='PUBLISHED'")==published_count
        assert not await pool.fetchval("select exists(select 1 from factor.factor_publications where factor_id=$1::uuid)",baseline['candidates'][0]['factor_id'])
    finally:
        await publisher.close()
        await consumer.stop()
        await admin.close()
        await legacy.close()
