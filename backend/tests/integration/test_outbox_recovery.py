import asyncio
from uuid import uuid4

import pytest

from apps.outbox_publisher.main import KafkaOutboxPublisher,PublisherSettings
from platforms.shared.adapters.postgres.outbox_repository import PostgresOutboxRepository,LOCAL_TENANT_ID
from platforms.shared.kernel.events import EventEnvelope


async def append(repository,index=0):
    event=EventEnvelope.create('test.outbox.v1',{'index':index},dedup_key='test:'+str(index),tenant_id=repository._tenant_id)
    await repository.append(event,aggregate_type='test',aggregate_id=str(index))
    return event


@pytest.mark.integration
async def test_expired_lease_recovers_and_rejects_late_updates(fresh_database_url):
    import asyncpg
    first=PostgresOutboxRepository(fresh_database_url)
    second=PostgresOutboxRepository(fresh_database_url)
    connection=await asyncpg.connect(fresh_database_url)
    try:
        event=await append(first)
        old=(await first.lease_batch(worker_id='old',lease_seconds=1))[0]
        assert not await second.lease_batch(worker_id='blocked')
        await connection.execute("update core.outbox_events set lease_until=now()-interval '1 second' where event_id=$1::uuid",event.event_id)
        new=(await second.lease_batch(worker_id='replacement'))[0]
        assert new.event_id==old.event_id and new.attempt==2 and new.lease_token!=old.lease_token
        assert not await first.mark_published(old.event_id,old.lease_token)
        assert not await first.mark_failed(old.event_id,old.lease_token)
        assert await first.renew_batch([old])==set()
        assert await second.mark_published(new.event_id,new.lease_token)
        assert not await second.mark_failed(new.event_id,new.lease_token)
        states=await connection.fetch('select attempt,state from core.outbox_delivery_attempts order by attempt')
        assert [(row['attempt'],row['state']) for row in states]==[(1,'EXPIRED'),(2,'PUBLISHED')]
        assert await connection.fetchval('select retry_count from core.outbox_events')==1
    finally:
        await connection.close()
        await first.close()
        await second.close()


@pytest.mark.integration
async def test_parallel_claims_and_tenant_boundaries(fresh_database_url):
    import asyncpg
    repository=PostgresOutboxRepository(fresh_database_url)
    other=PostgresOutboxRepository(fresh_database_url,str(uuid4()))
    connection=await asyncpg.connect(fresh_database_url)
    try:
        await connection.execute("insert into core.tenants(tenant_id,code,name) values ($1::uuid,'other','Other isolated test')",other._tenant_id)
        for index in range(12):
            await append(repository,index)
        await append(other,99)
        batches=await asyncio.gather(*(repository.lease_batch(worker_id='parallel-'+str(index),limit=3) for index in range(4)))
        assert len({event.event_id for batch in batches for event in batch})==12
        private=(await other.lease_batch(worker_id='other-owner'))[0]
        assert not await repository.mark_published(private.event_id,private.lease_token)
        assert await repository.renew_batch([private])==set()
        assert await other.mark_published(private.event_id,private.lease_token)
        assert await connection.fetchval('select count(*) from core.outbox_delivery_attempts')==13
    finally:
        await connection.close()
        await repository.close()
        await other.close()


@pytest.mark.integration
@pytest.mark.parametrize('failure',['expired','send_failed'])
async def test_failed_or_crashed_attempts_have_a_finite_retry_limit_and_durable_dead_letter(fresh_database_url,failure):
    import asyncpg
    repository=PostgresOutboxRepository(fresh_database_url)
    connection=await asyncpg.connect(fresh_database_url)
    try:
        event=await append(repository)
        for attempt in (1,2):
            leased=(await repository.lease_batch(worker_id='retry-worker',max_retries=2))[0]
            assert leased.attempt==attempt
            if failure=='expired':
                await connection.execute("update core.outbox_events set lease_until=now()-interval '1 second' where event_id=$1::uuid",event.event_id)
            else:
                assert await repository.mark_failed(event.event_id,leased.lease_token,failure_class='ControlledFailure',max_retries=2)
                delay=await connection.fetchval('select extract(epoch from next_attempt_at-now()) from core.outbox_events')
                assert delay>=(4 if attempt==1 else 9)
                await connection.execute('update core.outbox_events set next_attempt_at=now()')
        assert await repository.lease_batch(worker_id='after-limit',max_retries=2)==[]
        dead=await connection.fetchrow('select event_id,retry_count,failure_class from core.outbox_dead_letters')
        assert str(dead['event_id'])==event.event_id and dead['retry_count']==2
        assert dead['failure_class']==('LEASE_EXPIRED' if failure=='expired' else 'ControlledFailure')
        assert await connection.fetchval('select publish_status from core.outbox_events')=='DEAD'
    finally:
        await connection.close()
        await repository.close()


class FakeAcknowledgingProducer:
    """Transport double only; real PG state and original event identity are asserted."""
    def __init__(self,delay=0):
        self.sent=[]
        self.delay=delay
    async def send_and_wait(self,topic,*,key,value):
        self.sent.append((topic,key,value))
        await asyncio.sleep(self.delay)
    async def stop(self):
        pass


class SimulatedCrash(BaseException):
    pass


@pytest.mark.integration
async def test_acknowledged_but_unmarked_delivery_is_replayed_with_the_same_event(fresh_database_url,monkeypatch):
    import asyncpg
    first=KafkaOutboxPublisher(PublisherSettings(fresh_database_url,'unused-test-transport'))
    first._producer=FakeAcknowledgingProducer()
    second=KafkaOutboxPublisher(PublisherSettings(fresh_database_url,'unused-test-transport'))
    second._producer=FakeAcknowledgingProducer()
    connection=await asyncpg.connect(fresh_database_url)
    try:
        event=await append(first._outbox)
        async def crash(*args):
            raise SimulatedCrash()
        monkeypatch.setattr(first._outbox,'mark_published',crash)
        with pytest.raises(SimulatedCrash):
            await first.publish_once()
        assert len(first._producer.sent)==1
        await connection.execute("update core.outbox_events set lease_until=now()-interval '1 second' where event_id=$1::uuid",event.event_id)
        assert await second.publish_once()==1
        assert first._producer.sent==second._producer.sent
        assert await connection.fetchval('select publish_status from core.outbox_events')=='PUBLISHED'
    finally:
        await connection.close()
        await first.close()
        await second.close()


@pytest.mark.integration
async def test_pending_batch_leases_are_renewed_and_kafka_timeout_is_bounded(fresh_database_url):
    import asyncpg
    publisher=KafkaOutboxPublisher(PublisherSettings(fresh_database_url,'unused-test-transport',lease_seconds=1))
    publisher._producer=FakeAcknowledgingProducer(delay=0.65)
    connection=await asyncpg.connect(fresh_database_url)
    try:
        for index in range(3):
            await append(publisher._outbox,index)
        assert await publisher.publish_once()==3
        assert await connection.fetchval("select count(*) from core.outbox_delivery_attempts where state='PUBLISHED' and attempt=1")==3
        await append(publisher._outbox,4)
        publisher._settings=PublisherSettings(fresh_database_url,'unused-test-transport',lease_seconds=1,send_timeout_seconds=0.02)
        publisher._producer.delay=30
        assert await publisher.publish_once()==0
        assert await connection.fetchval("select last_failure_class from core.outbox_events where publish_status='FAILED'")=='TimeoutError'
    finally:
        await connection.close()
        await publisher.close()


@pytest.mark.integration
async def test_late_broker_ack_cannot_count_or_overwrite_replacement_lease(fresh_database_url):
    import asyncpg
    publisher=KafkaOutboxPublisher(PublisherSettings(fresh_database_url,'unused-test-transport'))
    replacement=PostgresOutboxRepository(fresh_database_url)
    connection=await asyncpg.connect(fresh_database_url)
    granted=[]
    class LateAck(FakeAcknowledgingProducer):
        async def send_and_wait(self,topic,*,key,value):
            self.sent.append((topic,key,value))
            await connection.execute("update core.outbox_events set lease_until=now()-interval '1 second'")
            granted.extend(await replacement.lease_batch(worker_id='replacement-owner'))
    publisher._producer=LateAck()
    try:
        await append(publisher._outbox)
        assert await publisher.publish_once()==0
        assert granted and await connection.fetchval('select publish_status from core.outbox_events')=='LEASED'
        current=granted[0]
        assert await replacement.mark_published(current.event_id,current.lease_token)
        assert await connection.fetchval('select lease_count from core.outbox_events')==2
    finally:
        await connection.close()
        await publisher.close()
        await replacement.close()


@pytest.mark.integration
async def test_dead_letter_replay_retains_event_identity_attempt_history_and_audit(fresh_database_url):
    import asyncpg
    from scripts.replay_outbox_dead_letters import replay
    repository=PostgresOutboxRepository(fresh_database_url)
    connection=await asyncpg.connect(fresh_database_url)
    try:
        event=await append(repository)
        owned=(await repository.lease_batch(worker_id='before-replay',max_retries=1))[0]
        assert await repository.mark_failed(event.event_id,owned.lease_token,failure_class='ControlledFailure',max_retries=1)
        assert await replay(database_url=fresh_database_url,limit=1,event_id=event.event_id,tenant_id=str(uuid4()))==0
        assert await replay(database_url=fresh_database_url,limit=1,event_id=event.event_id,reason='dependency recovered')==1
        assert await replay(database_url=fresh_database_url,limit=1,event_id=event.event_id)==0
        retried=(await repository.lease_batch(worker_id='after-replay'))[0]
        assert retried.event_id==event.event_id and retried.attempt==2 and retried.lease_token!=owned.lease_token
        assert await repository.mark_published(retried.event_id,retried.lease_token)
        assert await connection.fetchval('select count(*) from core.outbox_delivery_attempts')==2
        assert await connection.fetchval("select count(*) from core.audit_events where event_type='outbox.delivery.replayed.v1'")==1
    finally:
        await connection.close()
        await repository.close()
