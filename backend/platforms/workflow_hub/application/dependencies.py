"""Kafka notifications wait for CH visibility; they never execute research work."""
class DependencyNotifications:
    def __init__(self,repository):self.repository=repository

    async def execute(self,grant):
        payload=grant['payload'];repo=self.repository
        async with (await repo.pool()).acquire() as connection:
            await repo.fence(connection,str(grant['dispatch_id']),str(grant['lease_token']))
            ready=await connection.fetchval("select state='READY' from core.analytics_projections where projection_id=$1::uuid",payload['projection_id'])
        run=await repo.get_run(payload['run_id'])
        if (run is None or run['stage']!=payload['stage'] or run['generation']!=payload['generation']
                or run['state'] in {'CANCELLED','COMPLETED','NO_QUALIFIED_CANDIDATE','FAILED','BUDGET_EXHAUSTED'}):return True
        if not ready or run['state'] in {'RUNNING','PAUSED'}:return False
        if run['state']=='WAITING':await repo.control(payload['run_id'],'resume',expected_wait=(payload['generation'],payload['stage']))
        return True
