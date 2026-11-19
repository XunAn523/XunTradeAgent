"""Kafka notifications wait for CH visibility; they never execute research work."""
from datetime import datetime
class DependencyNotifications:
    def __init__(self,repository):self.repository=repository

    async def execute(self,grant):
        payload=grant['payload'];repo=self.repository
        async with (await repo.pool()).acquire() as connection:
            await repo.fence(connection,str(grant['dispatch_id']),str(grant['lease_token']))
            ready=await connection.fetchval("select state='READY' from core.analytics_projections where projection_id=$1::uuid",payload['projection_id'])
            if payload.get('not_before'):
                ready=ready and await connection.fetchval('select $1::timestamptz<=clock_timestamp()',datetime.fromisoformat(payload['not_before']))
        run=await repo.get_run(payload['run_id'])
        if (run is None or run['stage']!=payload['stage'] or run['generation']!=payload['generation']
                or run['state'] in {'CANCELLED','COMPLETED','NO_QUALIFIED_CANDIDATE','FAILED','BUDGET_EXHAUSTED'}):return True
        if not ready or run['state']=='RUNNING':return False
        # A paused run retains its ready dependency and is rechecked on explicit resume.
        if run['state']=='PAUSED':return True
        if run['state'] in {'WAITING','OBSERVING'}:await repo.control(payload['run_id'],'resume',expected_wait=(payload['generation'],payload['stage']))
        return True
