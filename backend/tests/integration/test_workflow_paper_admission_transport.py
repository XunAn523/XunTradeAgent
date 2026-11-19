from decimal import Decimal

import pytest

from platforms.shared.kernel.ids import new_uuid7
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery
from tests.workflow_support import technical_pipeline,pump_until


def configure(monkeypatch,path):
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(path/'archives'))
    monkeypatch.setenv('WORKFLOW_COMPUTE_DIR',str(path/'compute'))


async def test_dedicated_synthetic_account_admission_is_atomic_and_idempotent(dispatch_environment,tmp_path,monkeypatch):
    configure(monkeypatch,tmp_path)
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1');monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper')
    async with technical_pipeline(dispatch_environment,tmp_path) as f:
        pool=await f.repo.pool()
        original=await pool.fetchrow("select * from trading.account_balances where account_id='00000000-0000-0000-0000-000000000010' and currency='CNY'")
        await pump_until(f,'PAPER_ADMISSION')
        dispatch=(await f.repo.steps(f.run['run_id']))[-1]['dispatch_id']
        worker,record=await kafka_delivery(dispatch_environment,'workflow',dispatch,f.handlers['workflow'])
        try:await worker.process(record)
        finally:await worker.repository.close()
        assert (await f.repo.get_run(f.run['run_id']))['stage']=='PAPER_RUNNING'
        binding=await f.admission.get(f.run['run_id'])
        assert binding['account_id']!='00000000-0000-0000-0000-000000000010'
        assert binding['body']['policy']['decision_source']=='QUANT_STRATEGY'
        assert binding['body']['execution_config']['order_policy']=='day-orders-sized-to-participation-v1'
        assert await pool.fetchval('select count(*) from workflow.paper_bindings')==1
        assert await pool.fetchval('select available_cash from trading.account_balances where account_id=$1::uuid',binding['account_id'])==Decimal('1000000')
        assert await pool.fetchval('select sum(amount) from trading.cash_ledger_entries where account_id=$1::uuid',binding['account_id'])==Decimal('1000000')
        assert dict(await pool.fetchrow("select * from trading.account_balances where account_id='00000000-0000-0000-0000-000000000010' and currency='CNY'"))==dict(original)
        assert await pool.fetchval('select count(*) from trading.orders')==0
        with pytest.raises(Exception,match='Dedicated workflow'):
            await pool.execute('''insert into trading.order_intents(order_intent_id,tenant_id,account_id,client_order_id,source_type,
                instrument_id,side,order_type,quantity,time_in_force,quote_snapshot,state)
                values($1::uuid,'00000000-0000-0000-0000-000000000001',$2::uuid,'wrong-owner','MANUAL',
                'EQUITY:CN.SSE:600519','BUY','MARKET',100,'DAY','{}','ACCEPTED')''',new_uuid7(),binding['account_id'])
        with pytest.raises(Exception,match='immutable'):
            await pool.execute("update workflow.paper_bindings set seed_snapshot_hash=$2 where binding_id=$1::uuid",binding['binding_id'],'0'*64)


async def test_disabled_revoked_or_unlicensed_source_does_not_create_account(dispatch_environment,tmp_path,monkeypatch):
    configure(monkeypatch,tmp_path)
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1');monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','0');monkeypatch.setenv('EXECUTION_MODE','paper')
    async with technical_pipeline(dispatch_environment,tmp_path) as f:
        await pump_until(f,'PAPER_ADMISSION')
        pool=await f.repo.pool();identifier=f.run['run_id']
        async def execute():
            dispatch=(await f.repo.steps(identifier))[-1]['dispatch_id']
            worker,_=await kafka_delivery(dispatch_environment,'workflow',dispatch,f.handlers['workflow'])
            await worker.repository.close()
        await execute()
        assert (await f.repo.get_run(identifier))['reason']=='WORKFLOW_PAPER_DEPLOYMENT_REQUIRED'
        assert await pool.fetchval('select count(*) from workflow.paper_bindings')==0
        monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1')
        selected=await f.independent.selection(identifier)
        await pool.execute("insert into workflow.bundle_revocations(revocation_id,bundle_id,reason) values($1::uuid,$2::uuid,'CONTROLLED_TEST_REVOCATION')",new_uuid7(),selected['bundle_id'])
        await f.repo.control(identifier,'resume');await execute()
        assert (await f.repo.get_run(identifier))['reason']=='BUNDLE_QUALIFICATION_REVOKED'
        assert await pool.fetchval('select count(*) from workflow.paper_bindings')==0
        await pool.execute("update market.data_profiles set allow_paper=false where provider_id='parquet_replay'")
        await f.repo.control(identifier,'resume');await execute()
        assert (await f.repo.get_run(identifier))['reason']=='PAPER_SOURCE_USE_DENIED'
        assert await pool.fetchval('select count(*) from trading.accounts')==1
        assert await pool.fetchval('select count(*) from trading.orders')==0
