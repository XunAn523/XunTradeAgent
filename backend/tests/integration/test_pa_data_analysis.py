"""Real PG/Kafka/CH PA stages; explicitly pre-seeded upstream synthetic CH facts.

This component acceptance does not claim fresh Flink transport or elapsed Paper.
"""
import asyncio,os
from decimal import Decimal
import pytest
from platforms.workflow_hub.application.pa_inputs import PAInputs,PAStart
from platforms.workflow_hub.application.pa_analysis import PAAnalysis
from platforms.agent_trading_hub.adapters.pa_agent.deterministic_engine import DeterministicPAEngine
from platforms.agent_trading_hub.ports.analysis_engine import EngineStageResult
from platforms.data_hub.application.range_delivery import RangeDeliveryService
from platforms.data_hub.domain.instrument import AssetClass
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery
from tests.workflow_support import synthetic_study

ACCOUNT='00000000-0000-0000-0000-000000000010'

class ControlledProvider:
    def __init__(self,action):self.action=action;self.calls=[]
    def metadata(self):return {'provider_id':'controlled-fixture','configuration_hash':'f'*64,'prompt_version':'pa-controlled-v1','origin':'DETERMINISTIC_FIXTURE'}
    def engine(self):
        provider=self
        class Engine(DeterministicPAEngine):
            async def diagnose(self,*args,**kwargs):
                provider.calls.append('DIAGNOSIS');return await super().diagnose(*args,**kwargs)
            async def decide(self,snapshot,*args,**kwargs):
                provider.calls.append('DECISION');result=await super().decide(snapshot,*args,**kwargs)
                p=result.payload|{'trade_action':provider.action,'order_kind':'LIMIT','side':'BUY',
                    'entry_price':str(snapshot.closed_bars[-1].close),'stop_loss_price':str(snapshot.closed_bars[-1].close-Decimal('1')),
                    'take_profits':[str(snapshot.closed_bars[-1].close+Decimal('2'))],'protection_mode':'PRICE'}
                if provider.action=='NO_TRADE':p.update(order_kind='NO_TRADE',side=None,entry_price=None,stop_loss_price=None,take_profits=[],protection_mode='NO_STOP')
                return EngineStageResult(payload=p,audit={'origin':'CONTROLLED_COMPONENT_PREREQUISITE'})
        return Engine()

@pytest.mark.parametrize('action',['ENTER_LONG','NO_TRADE'])
async def test_pa_data_to_two_stage_plan_via_actual_kafka(dispatch_environment,tmp_path,monkeypatch,action):
    monkeypatch.setenv('ARTIFACT_STORE_ROOT',str(tmp_path/'artifacts'))
    f=await synthetic_study(dispatch_environment,tmp_path/'snapshots')
    inputs=PAInputs(dispatch_environment,f.snapshots);provider=ControlledProvider(action);analysis=PAAnalysis(inputs,provider)
    source=RangeDeliveryService(inputs.ranges,f.snapshots,analysis.analytics.facts)
    pool=await inputs.pool()
    try:
        await pool.execute("insert into pa.account_bindings(account_id,tenant_id,instrument_id,provider_id) values($1::uuid,$2::uuid,'EQUITY:CN.SSE:600519','parquet_replay')",ACCOUNT,LOCAL_TENANT_ID)
        # Controlled upstream prerequisite; actual end-to-end D0 is tested separately.
        await analysis.analytics.facts.append_bar_revisions(asset_class=AssetClass.EQUITY,bars=f.bars)
        request=PAStart(account_id=ACCOUNT,instrument_id='EQUITY:CN.SSE:600519',objective='受控合成行情验证')
        created=await inputs.create_request(request,'pa-data-component-'+action,provider.metadata())
        assert created['request_id']==(await inputs.create_request(request,'pa-data-component-'+action,provider.metadata()))['request_id']
        identifier=str(created['request_id']);errors=[]
        async def pa(grant):
            if grant['payload']['phase']=='DATA':return await inputs.data(grant)
            return await analysis.execute(grant)
        handlers={'pa-workflow':pa,'market-background':source.execute,'projection':analysis.analytics.project}
        deadline=asyncio.get_running_loop().time()+90
        while asyncio.get_running_loop().time()<deadline:
            run=await inputs.get(identifier)
            if run and run['state'] in {'WAITING_APPROVAL','STOPPED'}:break
            await inputs.recover_due()
            row=await pool.fetchrow("select * from core.dispatch_tasks where state in ('PENDING','WAITING') and eligible_at<=clock_timestamp() and kind=any($1::text[]) order by created_at limit 1",list(handlers))
            if row is None:await asyncio.sleep(.05);continue
            async def checked(grant):
                try:return await handlers[row['kind']](grant)
                except Exception as error:errors.append((type(error).__name__,str(error)));raise
            worker,record=await kafka_delivery(dispatch_environment,row['kind'],str(row['dispatch_id']),checked)
            try:await worker.process(record)
            finally:await worker.repository.close()
            assert not errors,errors
        else:raise AssertionError([dict(r) for r in await pool.fetch('select kind,state,last_failure_class from core.dispatch_tasks')])
        assert run['state']==('STOPPED' if action=='NO_TRADE' else 'WAITING_APPROVAL')
        assert provider.calls==['DIAGNOSIS','DECISION']
        assert await pool.fetchval('select count(*) from pa.stage_results')==2
        assert await pool.fetchval('select count(*) from trading.orders')==0
        assert await pool.fetchval('select count(*) from pa.model_calls')==0
        assert run['request']['model']['origin']=='DETERMINISTIC_FIXTURE'
        for stage in ('DIAGNOSIS','DECISION'):
            result=await analysis.result(identifier,stage);assert result['projection_state']=='READY'
    finally:
        await source.close();await analysis.close();await inputs.close();await f.repo.close();await f.snapshots.close()
