"""Bounded recovery over a durable, separately leased delivery generation."""
import asyncio

from platforms.shared.adapters.postgres.consumer_repository import PostgresConsumerRepository,TERMINAL
from platforms.shared.kernel.consumer_replay import ConsumerReplayLeaseLost
from platforms.shared.kernel.ids import new_uuid7


class ConsumerReplayWorker:
    def __init__(self,repository,processor_factory,*,worker_id=None,attempt_timeout_seconds=45,retry_seconds=1):
        if not 0<attempt_timeout_seconds<=45 or not .01<=retry_seconds<=5:
            raise ValueError('Invalid replay processing budget')
        self.repository,self.processor_factory=repository,processor_factory
        self.worker_id=worker_id or 'consumer-replay-'+new_uuid7()
        self.attempt_timeout_seconds,self.retry_seconds=attempt_timeout_seconds,retry_seconds

    async def run_once(self,replay_id=None):
        owned=await self.repository.claim(self.worker_id,replay_id=replay_id) if replay_id is not None else await self.repository.claim(self.worker_id)
        if owned is None:
            return None
        if owned.get('handled_without_execution'):
            return owned['request']
        bound=PostgresConsumerRepository(self.repository._database_url,consumer_name=self.repository.consumer_name,
            tenant_id=self.repository.tenant_id,replay=self.repository.binding(owned))
        try:
            async with asyncio.timeout(self.attempt_timeout_seconds):
                message=await self.repository.original_message(owned)
                processor=self.processor_factory(bound)
                while True:
                    result=await processor.process(message)
                    if result['state'] in TERMINAL:
                        if not await self.repository.complete(owned['replay_id'],owned['lease_token']):
                            raise ConsumerReplayLeaseLost('Replay completion ownership expired')
                        return await self.repository.get_request(owned['replay_id'])
                    await asyncio.sleep(self.retry_seconds)
        except Exception as error:
            await self.repository.release(owned['replay_id'],owned['lease_token'],type(error).__name__)
            return await self.repository.get_request(owned['replay_id'])
        finally:
            await bound.close()
