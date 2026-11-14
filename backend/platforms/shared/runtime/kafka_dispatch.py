"""Kafka-triggered bounded execution; PG records ownership, outcome and redelivery state."""
import asyncio
from contextlib import suppress
import json
import os
from uuid import UUID

from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository,LOCAL_TENANT_ID
from platforms.shared.kernel.dispatch import CONTRACTS
from platforms.shared.kernel.ids import new_uuid7


class KafkaDispatchWorker:
    def __init__(self,database_url,kinds,handler,*,bootstrap=None,group=None,scope_name='',capabilities=None):
        self.repository=DispatchRepository(database_url)
        self.kinds=tuple(kinds)
        self.topics={topic:kind for kind in kinds for topic in (CONTRACTS[kind].topic,CONTRACTS[kind].retry_topic)}
        self.handler=handler
        self.bootstrap=bootstrap or os.environ['KAFKA_BOOTSTRAP_SERVERS']
        self.group=group or 'xuntrade-unified-'+CONTRACTS[self.kinds[0]].component+'-v1'
        self.worker_id=CONTRACTS[self.kinds[0]].component+'-'+new_uuid7()
        self.consumer=None
        self.scope_name,self.capabilities=scope_name,capabilities

    async def process(self,record):
        kind=self.topics[record.topic]
        try:
            if len(record.value)>CONTRACTS[kind].max_bytes:raise ValueError('MESSAGE_SIZE')
            message=json.loads(record.value)
            if message.get('tenant_id')!=LOCAL_TENANT_ID or message.get('event_type')!=record.topic or message.get('schema_version')!=1:
                raise ValueError('MESSAGE_SCOPE')
            payload=message['payload']
            identifier=str(UUID(payload['dispatch_id']))
            generation=payload['generation']
            if type(generation) is not int or generation<0:raise ValueError('MESSAGE_GENERATION')
        except (ValueError,KeyError,TypeError,AttributeError):
            await self.repository.reject(record,kind,'INVALID_DISPATCH_ENVELOPE')
            return
        try:grant=await self.repository.claim(identifier,kind,self.worker_id,generation=generation)
        except ValueError:
            await self.repository.reject(record,kind,'UNKNOWN_DISPATCH_SCOPE')
            return
        if grant is None:return
        token=str(grant['lease_token'])
        if kind.startswith('market-') and grant.get('collection_expired'):
            await self.repository.finish(identifier,token,completed=False,error='CollectionRetryBudgetExpired',
                detail={'error_class':'CollectionRetryBudgetExpired','reason':'RETRY_BUDGET_EXPIRED','stage':'collection','retryable':False,'deferred':False})
            return
        execution=asyncio.create_task(self.handler(grant))
        async def renew():
            while True:
                await asyncio.sleep(5)
                try:valid=await self.repository.renew(identifier,token)
                except BaseException:
                    execution.cancel()
                    raise
                if not valid:
                    execution.cancel()
                    raise RuntimeError('Dispatch lease lost')
        heartbeat=asyncio.create_task(renew())
        try:
            completed=await execution
            await self.repository.finish(identifier,token,completed=bool(completed))
        except asyncio.CancelledError:
            execution.cancel()
            with suppress(asyncio.CancelledError):await execution
            raise
        except Exception as error:
            from platforms.shared.kernel.collection_failures import diagnostic
            detail=diagnostic(error) if kind.startswith('market-') else None
            await self.repository.finish(identifier,token,completed=False,error=type(error).__name__[:120],detail=detail)
        finally:
            heartbeat.cancel()
            with suppress(asyncio.CancelledError):await heartbeat

    async def run(self,*,once=False):
        from aiokafka import AIOKafkaConsumer
        from aiokafka.structs import TopicPartition
        from aiokafka.errors import CommitFailedError,IllegalStateError
        from platforms.shared.runtime.worker_heartbeat import WorkerHeartbeat
        self.consumer=AIOKafkaConsumer(*self.topics,bootstrap_servers=self.bootstrap,group_id=self.group,
            enable_auto_commit=False,auto_offset_reset='earliest',max_poll_interval_ms=3600000,
            max_poll_records=1,request_timeout_ms=15000)
        try:
            await self.consumer.start()
            async with WorkerHeartbeat(self.repository.database_url,CONTRACTS[self.kinds[0]].component,scope_name=self.scope_name,capabilities=self.capabilities) as health:
                health.mark('READY')
                while True:
                    if len(self.kinds)>1:
                        # Check interactive/detail/background in catalogue order, without draining a low-priority backlog first.
                        batches={}
                        assigned=self.consumer.assignment()
                        for kind in self.kinds:
                            contract=CONTRACTS[kind]
                            partitions=[part for part in assigned if part.topic in (contract.topic,contract.retry_topic)]
                            if not partitions:continue
                            batches=await self.consumer.getmany(*partitions,timeout_ms=25,max_records=1)
                            if batches:break
                    else:batches=await self.consumer.getmany(timeout_ms=1000,max_records=1)
                    for partition,records in batches.items():
                        for record in records:
                            await self.process(record)
                            try:await self.consumer.commit({partition:record.offset+1})
                            except (CommitFailedError,IllegalStateError):pass
                            if once:return
        finally:
            await self.consumer.stop()
            await self.repository.close()
