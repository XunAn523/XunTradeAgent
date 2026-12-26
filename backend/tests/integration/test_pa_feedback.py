"""Kafka feedback reconciles the original ledger, including controlled fill prerequisites."""
import asyncio,json
from datetime import timedelta
import pytest
from platforms.workflow_hub.application.pa_feedback import PAFeedback
from platforms.workflow_hub.application.pa_controls import PAControls
from platforms.workflow_hub.application.pa_inputs import PAStart
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from tests.integration.test_pa_execution import execution_case,controlled_accept
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery

async def audit(f,identifier,*,cause='CONTROLLED_AUDIT'):
    feedback=PAFeedback(f.pa,f.analytics,f.execution.writer.ledger)
    task=await f.pa.enqueue('pa-workflow',identifier,'explicit-audit:'+identifier+':'+cause,{'request_id':identifier,'phase':'RECONCILIATION','cause_key':cause})
    handlers={'pa-workflow':feedback.execute,'projection':f.analytics.project};errors=[]
    deadline=asyncio.get_running_loop().time()+60
    while asyncio.get_running_loop().time()<deadline:
        if (await f.pa.get(identifier))['state']=='FAILED':raise AssertionError('Unexpected failed run')
        if (await f.pool.fetchval('select state from core.dispatch_tasks where dispatch_id=$1::uuid',task))=='SUCCEEDED':
            return await f.pool.fetchrow('select * from pa.reconciliations where run_id=$1::uuid and cause_key=$2',identifier,cause)
        await f.pa.recover_due()
        # Emulate the two independent consumers for this audit. Other
        # order/fill events can enqueue independent reconciliations, so
        # only dispatch this explicit command and its own projection.
        row=await f.pool.fetchrow("""
            select * from core.dispatch_tasks
            where state in ('PENDING','WAITING') and eligible_at<=clock_timestamp()
              and ((kind='pa-workflow' and dispatch_id=$1::uuid and payload->>'phase'='RECONCILIATION')
                or (kind='projection' and aggregate_id in (
                    select projection_id::text from pa.reconciliations
                    where run_id=$2::uuid and cause_key=$3)))
            order by case when kind='projection' then 0 else 1 end,delivery_count,created_at,dispatch_id limit 1
        """,task,identifier,cause)
        if row is None:await asyncio.sleep(.05);continue
        async def checked(grant):
            try:return await handlers[row['kind']](grant)
            except Exception as error:errors.append((type(error).__name__,str(error)));raise
        worker,record=await kafka_delivery(f.pa.database_url,row['kind'],str(row['dispatch_id']),checked)
        try:await worker.process(record)
        finally:await worker.repository.close()
        assert not errors,errors
    raise AssertionError('PA feedback deadline')

async def test_pa_financial_replay_and_ch_feedback_are_idempotent(execution_case):
    f=execution_case;entry,identifier,_=await controlled_accept(f)
    async with f.pool.acquire() as c,c.transaction():await f.execution.writer.ledger.fill_order(c,entry.order_id,f.bars[-2],previous_close=f.bars[-3].close)
    row=await audit(f,identifier);body=json.loads(row['body'])
    assert canonical_hash(body)==row['body_hash']
    assert body['financial']['quantity']=='200' and body['financial']['fill_count']==1
    assert body['financial']['total_fees']!='0'
    assert body['feedback']['automatic_prompt_change'] is False and body['actual_runtime_sessions']==0
    assert (await f.pa.get(identifier))['state']=='OBSERVING'
    assert [body]==await f.analytics.read_points(str(row['projection_id']),'reconciliations',0,1)
    assert await f.pool.fetchval("select count(*) from core.dispatch_tasks where payload->>'phase'='RECONCILIATION'")>=3
    with pytest.raises(Exception,match='immutable'):await f.pool.execute('delete from pa.reconciliations')

async def test_pa_cash_corruption_prevents_feedback_success(execution_case):
    f=execution_case;_,identifier,_=await controlled_accept(f)
    await f.pool.execute('update trading.account_balances set available_cash=available_cash+1 where account_id=$1::uuid',f.account)
    task=await f.pa.enqueue('pa-workflow',identifier,'bad-audit:'+identifier,{'request_id':identifier,'phase':'RECONCILIATION','cause_key':'CORRUPTION'})
    grant=await f.pa.claim(task,'pa-workflow','controlled')
    with pytest.raises(ValueError,match='RECONCILIATION'):await PAFeedback(f.pa,f.analytics,f.execution.writer.ledger).execute(grant)
    assert await f.pool.fetchval('select count(*) from pa.reconciliations')==0

async def test_pa_pause_resume_d0_is_durable_and_idempotent(execution_case):
    f=execution_case;model={'origin':'DETERMINISTIC_FIXTURE','provider_id':'controlled-fixture','configuration_hash':'f'*64,'prompt_version':'pa-controlled-v1'}
    parent=await f.pa.create_request(PAStart(account_id=f.account,instrument_id='EQUITY:CN.SSE:600519',objective='受控恢复入口'),'pa-resume-controlled',model)
    identifier=str(parent['request_id']);controls=PAControls(f.pa)
    paused=await controls.execute(identifier,'PAUSE','pause-controlled')
    assert paused==await controls.execute(identifier,'PAUSE','pause-controlled') and paused['state']=='PAUSED'
    resumed=await controls.execute(identifier,'RESUME','resume-controlled')
    assert resumed==await controls.execute(identifier,'RESUME','resume-controlled') and resumed['state']=='QUEUED'
    assert await f.pool.fetchval('select count(*) from pa.controls')==2
    assert await f.pool.fetchval('select count(*) from trading.orders')==0
    assert await f.pool.fetchval('select count(*) from pa.model_calls')==0
