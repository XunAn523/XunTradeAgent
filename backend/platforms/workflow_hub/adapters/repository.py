"""PG state transitions and their Kafka dispatch are accepted in one transaction."""
import json

from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository, decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.contracts import Stage, StageResult, WorkflowRequest, successor

TERMINAL = {'CANCELLED','COMPLETED','NO_QUALIFIED_CANDIDATE','BUDGET_EXHAUSTED','FAILED'}


class WorkflowConflict(ValueError):
    pass


class WorkflowRepository(DispatchRepository):
    @staticmethod
    def public(row):
        if row is None:
            return None
        return {key: str(value) if key in {'run_id','current_step_id'} and value is not None else value
                for key,value in dict(row).items() if key != 'tenant_id'} | {'request':decoded(row['request'])}

    async def create(self, request: WorkflowRequest, key):
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():
                return await self.create_in(connection,request,key)

    async def create_in(self,connection,request: WorkflowRequest,key):
        """Internal transaction composition for a fenced, budget-linked successor."""
        await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))', 'quant-workflow:'+key)
        row = await connection.fetchrow('select * from workflow.runs where tenant_id=$1::uuid and idempotency_key=$2', LOCAL_TENANT_ID,key)
        if row:
            if row['request_hash'] != request.identity():
                raise WorkflowConflict('Workflow idempotency key has different parameters')
            return self.public(row)
        run_id = new_uuid7()
        await connection.execute("""insert into workflow.runs(run_id,tenant_id,idempotency_key,request_hash,request,state,stage)
            values($1::uuid,$2::uuid,$3,$4,$5::jsonb,'QUEUED',$6)""",run_id,LOCAL_TENANT_ID,key,request.identity(),request.model_dump_json(),Stage.DATA_CHECK)
        await self._new_step(connection, run_id, 0, Stage.DATA_CHECK, dispatch=True)
        return self.public(await connection.fetchrow('select * from workflow.runs where run_id=$1::uuid',run_id))

    async def _dispatch_step(self, connection, run_id, step_id, version):
        identifier = await self.enqueue_in(connection,'workflow',run_id,f'{step_id}:{version}',{'run_id':run_id,'step_id':step_id})
        await connection.execute('update workflow.steps set dispatch_id=$2::uuid where step_id=$1::uuid',step_id,identifier)

    async def _new_step(self, connection, run_id, generation, stage, *, dispatch):
        step_id = new_uuid7()
        await connection.execute("insert into workflow.steps(step_id,run_id,generation,stage,state) values($1::uuid,$2::uuid,$3,$4,'QUEUED')",step_id,run_id,generation,stage)
        row = await connection.fetchrow('''update workflow.runs set current_step_id=$2::uuid,stage=$3,
            version=version+1,updated_at=clock_timestamp() where run_id=$1::uuid returning version''',run_id,step_id,stage)
        if dispatch:
            await self._dispatch_step(connection,run_id,step_id,row['version'])

    async def get_run(self, run_id):
        row = await (await self.pool()).fetchrow('select * from workflow.runs where tenant_id=$1::uuid and run_id=$2::uuid',LOCAL_TENANT_ID,run_id)
        return self.public(row)

    async def list_runs(self, limit=20):
        rows = await (await self.pool()).fetch('select * from workflow.runs where tenant_id=$1::uuid order by created_at desc,run_id desc limit $2',LOCAL_TENANT_ID,limit)
        return [self.public(row) for row in rows]

    async def steps(self, run_id):
        rows = await (await self.pool()).fetch('''select s.* from workflow.steps s join workflow.runs r using(run_id)
            where r.tenant_id=$1::uuid and r.run_id=$2::uuid
            order by s.generation,array_position($3::text[],s.stage),s.step_id''',LOCAL_TENANT_ID,run_id,[str(stage) for stage in Stage])
        for row in rows:
            if row['result'] is not None and canonical_hash(decoded(row['result']))!=row['result_hash']:
                raise WorkflowConflict('Workflow stage result integrity check failed')
        return [{**dict(row),'step_id':str(row['step_id']),'run_id':str(row['run_id']),
                 'dispatch_id':str(row['dispatch_id']) if row['dispatch_id'] else None,
                 'result':decoded(row['result'])} for row in rows]

    async def control(self, run_id, action, *, expected_wait=None):
        if action not in {'pause','resume','cancel'}:
            raise WorkflowConflict('Unsupported workflow command')
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():
                row = await connection.fetchrow('select * from workflow.runs where tenant_id=$1::uuid and run_id=$2::uuid for update',LOCAL_TENANT_ID,run_id)
                if row is None:
                    return None
                if expected_wait is not None and (row['state'] not in {'WAITING','OBSERVING'} or
                        (row['generation'],row['stage'])!=expected_wait):
                    return self.public(row)
                if row['state'] in TERMINAL:
                    return self.public(row)
                if action=='resume':
                    if row['state'] not in {'PAUSED','WAITING','OBSERVING'}:
                        return self.public(row)
                    step = await connection.fetchrow('select * from workflow.steps where step_id=$1 for update',row['current_step_id'])
                    state = 'RUNNING' if step['state']=='RUNNING' else 'QUEUED'
                    if step['state']!='RUNNING':
                        await connection.execute("update workflow.steps set state='QUEUED' where step_id=$1",step['step_id'])
                        await self._dispatch_step(connection,run_id,str(step['step_id']),row['version']+1)
                else:
                    state = 'PAUSED' if action=='pause' else 'CANCELLED'
                    if action=='cancel':
                        await connection.execute("update workflow.steps set state='CANCELLED' where step_id=$1 and state in ('QUEUED','RUNNING','WAITING')",row['current_step_id'])
                updated = await connection.fetchrow('''update workflow.runs set state=$2,reason=null,version=version+1,
                    updated_at=clock_timestamp() where run_id=$1::uuid returning *''',run_id,state)
                return self.public(updated)

    async def begin(self, grant):
        run_id, step_id = grant['payload']['run_id'], grant['payload']['step_id']
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():
                await self.fence(connection,str(grant['dispatch_id']),str(grant['lease_token']))
                row = await connection.fetchrow('select * from workflow.runs where tenant_id=$1::uuid and run_id=$2::uuid for update',LOCAL_TENANT_ID,run_id)
                if row is None or str(row['current_step_id'])!=step_id or row['state'] in TERMINAL|{'PAUSED','WAITING','OBSERVING'}:
                    return None
                step = await connection.fetchrow('select * from workflow.steps where step_id=$1::uuid for update',step_id)
                if str(step['dispatch_id'])!=str(grant['dispatch_id']) or step['state'] not in {'QUEUED','RUNNING'}:
                    return None
                plan = WorkflowRequest.model_validate(decoded(row['request']))
                if row['stage_attempts'] >= plan.budget.max_stage_attempts:
                    await connection.execute("update workflow.runs set state='BUDGET_EXHAUSTED',reason='STAGE_ATTEMPT_LIMIT',version=version+1,updated_at=clock_timestamp() where run_id=$1::uuid",run_id)
                    await connection.execute("update workflow.steps set state='STOPPED' where step_id=$1::uuid",step_id)
                    return None
                await connection.execute("update workflow.runs set state='RUNNING',stage_attempts=stage_attempts+1,updated_at=clock_timestamp() where run_id=$1::uuid",run_id)
                await connection.execute("update workflow.steps set state='RUNNING' where step_id=$1::uuid",step_id)
                await connection.execute("update workflow.attempts set state='INTERRUPTED',completed_at=clock_timestamp() where step_id=$1::uuid and state='RUNNING'",step_id)
                await connection.execute("""insert into workflow.attempts(attempt_id,step_id,dispatch_id,delivery_count,state)
                    values($1::uuid,$2::uuid,$3::uuid,$4,'RUNNING')""",new_uuid7(),step_id,str(grant['dispatch_id']),grant['delivery_count'])
                previous = await connection.fetch('select stage,result,result_hash from workflow.steps where run_id=$1::uuid and result is not null order by created_at',run_id)
                if any(canonical_hash(decoded(r['result']))!=r['result_hash'] for r in previous):
                    raise WorkflowConflict('Workflow stage result integrity check failed')
                return {'run_id':run_id,'step_id':step_id,'generation':row['generation'],'stage':Stage(row['stage']),
                        'request':plan,'previous':[{'stage':r['stage'],'result':decoded(r['result']),'result_hash':r['result_hash']} for r in previous]}

    async def complete(self, grant, result: StageResult):
        # Results are only supplied by registered server handlers, never an HTTP endpoint.
        raw = result.model_dump(mode='json')
        if len(json.dumps(raw).encode())>32768:
            raise WorkflowConflict('Stage receipts must contain small immutable references')
        run_id, step_id = grant['payload']['run_id'], grant['payload']['step_id']
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():
                await self.fence(connection,str(grant['dispatch_id']),str(grant['lease_token']))
                row = await connection.fetchrow('select * from workflow.runs where tenant_id=$1::uuid and run_id=$2::uuid for update',LOCAL_TENANT_ID,run_id)
                if row is None or row['state'] in TERMINAL or str(row['current_step_id'])!=step_id:
                    await self._attempt_result(connection,grant,raw,'IGNORED')
                    return False
                step = await connection.fetchrow('select * from workflow.steps where step_id=$1::uuid for update',step_id)
                if step['state']!='RUNNING' or str(step['dispatch_id'])!=str(grant['dispatch_id']):
                    return False
                await self._attempt_result(connection,grant,raw,result.disposition)
                paused = row['state']=='PAUSED'
                if result.disposition in {'WAIT','OBSERVE'}:
                    state = 'OBSERVING' if result.disposition=='OBSERVE' else 'WAITING'
                    # Waiting receipts are not final accepted outputs and do not authorize transitions.
                    await connection.execute("update workflow.steps set state='WAITING' where step_id=$1::uuid",step_id)
                else:
                    refining=result.disposition in {'REFINE_FACTORS','REFINE_COMBINATION'}
                    if refining:
                        target=Stage.FACTOR_SEARCH if result.disposition=='REFINE_FACTORS' else Stage.COMBINATION
                        plan=await connection.fetchrow('select * from workflow.refinement_plans where run_id=$1::uuid and generation=$2',run_id,row['generation']+1)
                        request=WorkflowRequest.model_validate(decoded(row['request']))
                        sealed=await connection.fetchval('select holdout_bundle_hash is not null from workflow.study_designs where run_id=$1::uuid',run_id)
                        if (row['stage']!=Stage.ATTRIBUTION or row['generation']+1>=request.budget.max_generations or sealed
                                or plan is None or plan['action']!=str(target) or canonical_hash(decoded(plan['body']))!=plan['body_hash']
                                or result.references.get('refinement_plan_id')!=str(plan['plan_id'])
                                or result.references.get('refinement_plan_hash')!=plan['body_hash']):
                            raise WorkflowConflict('Refinement transition lacks fixed authority or budget')
                    await connection.execute("""update workflow.steps set state='SUCCEEDED',result=$2::jsonb,result_hash=$3,
                        completed_at=clock_timestamp() where step_id=$1::uuid""",step_id,json.dumps(raw),canonical_hash(raw))
                    next_stage = target if refining else successor(row['stage'],decoded(row['request'])['mode']) if result.disposition=='ADVANCE' else None
                    state = 'QUEUED' if next_stage else 'COMPLETED' if result.disposition=='ADVANCE' else 'NO_QUALIFIED_CANDIDATE'
                    if next_stage:
                        generation=row['generation']+int(refining)
                        if refining:await connection.execute('update workflow.runs set generation=$2 where run_id=$1::uuid',run_id,generation)
                        await self._new_step(connection,run_id,generation,next_stage,dispatch=not paused)
                if paused and state not in TERMINAL:
                    state = 'PAUSED'
                await connection.execute('''update workflow.runs set state=$2,reason=$3,version=version+1,
                    updated_at=clock_timestamp() where run_id=$1::uuid''',run_id,state,result.reason)
                return True

    async def _attempt_result(self, connection, grant, raw, state):
        await connection.execute('''update workflow.attempts set state=$3,result=$4::jsonb,result_hash=$5,
            completed_at=clock_timestamp() where dispatch_id=$1::uuid and delivery_count=$2 and state='RUNNING' ''',
            str(grant['dispatch_id']),grant['delivery_count'],state,json.dumps(raw),canonical_hash(raw))
