"""Append-only control and historical eligibility fixtures; no elapsed proof."""
import asyncio
from datetime import timedelta
import json

import pytest
from fastapi import FastAPI
from httpx import ASGITransport,AsyncClient

from apps.api.src.routers.workflows import router
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.kernel.ids import new_uuid7
from platforms.workflow_hub.application.paper_controls import BundlePaperControls,execution_control
from tests.integration.test_kafka_dispatch import dispatch_environment
from tests.integration.test_workflow_paper_routing import bundle_routing,process


async def test_completed_research_has_independent_idempotent_paper_control(bundle_routing,monkeypatch):
    f=bundle_routing;pool=f.pool;service=BundlePaperControls(f.repo)
    before=await pool.fetchrow('select body,body_hash from workflow.paper_bindings')
    await pool.execute("update workflow.runs set state='COMPLETED' where run_id=$1::uuid",f.run_id)
    results=await asyncio.gather(*(service.execute(f.run_id,'pause','one-binding-pause') for _ in range(4)))
    assert all(result==results[0] for result in results) and results[0]['state']=='PAUSED'
    assert (await f.repo.get_run(f.run_id))['state']=='COMPLETED'
    assert await pool.fetchval('select count(*) from workflow.paper_binding_commands')==1
    with pytest.raises(ValueError,match='different parameters'):await service.execute(f.run_id,'resume','one-binding-pause')
    resumed=await service.execute(f.run_id,'resume','one-binding-resume')
    assert resumed['state']=='ACTIVE' and resumed['state_changed']
    same=await service.execute(f.run_id,'resume','already-active-resume')
    assert not same['state_changed']
    assert dict(await pool.fetchrow('select body,body_hash from workflow.paper_bindings'))==dict(before)
    with pytest.raises(Exception,match='immutable'):
        await pool.execute("delete from workflow.paper_binding_commands where command_id=$1::uuid",resumed['command_id'])
    monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','0')
    assert (await service.execute(f.run_id,'pause','disabled-still-pause'))['state']=='PAUSED'
    with pytest.raises(ValueError,match='disabled'):await service.execute(f.run_id,'resume','disabled-cannot-resume')


async def test_binding_http_checks_rights_and_retains_funding(bundle_routing):
    f=bundle_routing;app=FastAPI();app.state.workflow_repository=f.repo;app.include_router(router)
    cash=await f.pool.fetchval('select available_cash from trading.account_balances where account_id=$1::uuid',f.account_id)
    async with AsyncClient(transport=ASGITransport(app=app),base_url='http://test') as client:
        url='/v1/quant-workflows/'+f.run_id+'/paper/'
        assert (await client.post(url+'pause',headers={'Idempotency-Key':'http-binding-pause'})).status_code==200
        await f.pool.execute("update market.data_profiles set allow_paper=false where provider_id='parquet_replay'")
        assert (await client.post(url+'resume',headers={'Idempotency-Key':'http-binding-resume'})).status_code==409
        assert await f.pool.fetchval('select state from workflow.paper_bindings')=='PAUSED'
        assert (await client.post(url+'advance',headers={'Idempotency-Key':'forged-advance-paper'})).status_code==409
    assert await f.pool.fetchval('select available_cash from trading.account_balances where account_id=$1::uuid',f.account_id)==cash
    assert await f.pool.fetchval('select count(*) from trading.orders')==0


async def test_root_pause_resume_is_recorded_but_observation_wake_is_not(bundle_routing):
    f=bundle_routing
    await f.repo.control(f.run_id,'resume')  # OBSERVING -> QUEUED is dependency wake, not human resume.
    assert await f.pool.fetchval('select count(*) from workflow.paper_binding_commands')==0
    await f.repo.control(f.run_id,'pause');await f.repo.control(f.run_id,'resume')
    rows=await f.pool.fetch('select action,source from workflow.paper_binding_commands order by sequence')
    assert [(row['action'],row['source']) for row in rows]==[('PAUSE','WORKFLOW'),('RESUME','WORKFLOW')]


async def historical_command(f,action,at):
    marker={'evidence':'CONTROLLED_HISTORICAL_FINANCIAL_PREREQUISITE'}
    await f.pool.execute('''insert into workflow.paper_binding_commands(command_id,binding_id,source,action,state_changed,
        idempotency_key,request_hash,result,result_hash,created_at) values($1::uuid,$2::uuid,'BINDING',$3,true,$4,$5,$6::jsonb,$5,$7)''',
        new_uuid7(),f.binding_id,action,'historical-control:'+new_uuid7(),canonical_hash(marker),json.dumps(marker),at)


@pytest.mark.parametrize('at_open_paused',[False,True])
async def test_resume_never_revives_old_normal_target_or_paused_opening(bundle_routing,at_open_paused):
    f=bundle_routing;bar=f.bars[0]
    # Historical command rows are declared financial prerequisites, not real commands or dates.
    await historical_command(f,'PAUSE',bar.open_time-timedelta(hours=1))
    await historical_command(f,'RESUME',bar.open_time+(timedelta(hours=1) if at_open_paused else -timedelta(minutes=30)))
    target=await f.pool.fetchrow('select * from workflow.paper_targets')
    async with f.pool.acquire() as c:
        permitted,fresh=await execution_control(c,target['binding_id'],target,bar.open_time)
        assert permitted is not at_open_paused and not fresh
    result=await process(f,0)
    assert result['state']=='SUCCEEDED',result
    receipt=result['result']['strategy_signal']['sources']['QUANT_STRATEGY'][0]
    assert receipt['execution']['reason']==('EXECUTION_OPEN_WAS_PAUSED' if at_open_paused else 'NO_ADJACENT_TARGET')
    assert await f.pool.fetchval('select count(*) from trading.fills')==0
    assert receipt['target']['state']=='ACCEPTED'


async def test_prepared_decision_cannot_cross_binding_pause(bundle_routing):
    f=bundle_routing;prepared=await f.router.prepare(f.bars[0])
    await BundlePaperControls(f.repo).execute(f.run_id,'pause','pause-prepared-bundle')
    async with f.pool.acquire() as c,c.transaction():
        result=await f.router.route(c,prepared,f.bars[0])
        assert result['sources']['QUANT_STRATEGY'][0]['execution']['state']=='BLOCKED'
    assert await f.pool.fetchval('select count(*) from trading.orders')==0


@pytest.mark.parametrize('issue',['revoked','cash'])
async def test_resume_rechecks_qualification_and_financial_consistency(bundle_routing,issue):
    f=bundle_routing;service=BundlePaperControls(f.repo)
    await service.execute(f.run_id,'pause','before-negative-resume')
    if issue=='revoked':
        await f.pool.execute("insert into workflow.bundle_revocations(revocation_id,bundle_id,reason) select $1::uuid,bundle_id,'CONTROLLED_REVOKE' from workflow.paper_bindings",new_uuid7())
    else:await f.pool.execute('update trading.account_balances set available_cash=available_cash+1 where account_id=$1::uuid',f.account_id)
    with pytest.raises(ValueError):await service.execute(f.run_id,'resume','negative-resume-denied')
    assert await f.pool.fetchval('select state from workflow.paper_bindings')=='PAUSED'
    assert await f.pool.fetchval('select count(*) from workflow.paper_binding_commands')==1


@pytest.mark.parametrize('issue',['stale_target','paused_open','existing_order'])
async def test_direct_order_cannot_bypass_resume_timeline(bundle_routing,issue):
    from decimal import Decimal
    from platforms.trading_hub.domain.models import OrderIntent,OrderSide,OrderType,QuoteSnapshot,TimeInForce
    from platforms.data_hub.domain.instrument import AssetClass
    from platforms.trading_hub.domain.execution_contracts import execution_hash
    from datetime import datetime
    f=bundle_routing;bar=f.bars[0]
    if issue!='existing_order':
        await historical_command(f,'PAUSE',bar.open_time-timedelta(hours=1))
        await historical_command(f,'RESUME',bar.open_time+(timedelta(minutes=1) if issue=='paused_open' else -timedelta(minutes=1)))
    target=await f.pool.fetchrow('select * from workflow.paper_targets');raw=json.loads(target['body'])['quote']
    quote=QuoteSnapshot(raw['provider_id'],raw['instrument_id'],bar.timeframe,Decimal(raw['price']),datetime.fromisoformat(raw['observed_at']),raw['source_hash'])
    quantity=(Decimal(1000000)*Decimal('.25')/bar.open//100)*100
    intent=OrderIntent(bar.instrument_id,AssetClass.EQUITY,OrderSide.BUY,OrderType.MARKET,quantity,None,None,None,TimeInForce.DAY,quote,'cannot-bypass-resume')
    request={'workflow_bundle_request':{'binding_id':f.binding_id,'target_id':str(target['target_id']),'execution_open':bar.open_time.isoformat(),'execution_bar_hash':execution_hash(bar.to_dict())}}
    # Exact closed fact is a declared historical prerequisite, just as in ledger tests.
    await f.matcher.match_closed_bar(bar)
    async with f.pool.acquire() as c:
        if issue=='existing_order':
            async with c.transaction():
                order=await f.matcher.writer.accept(c,intent,account_id=f.account_id,source_type='QUANT_STRATEGY',source_id=str(target['target_id']),frozen=request)
            await f.repo.control(f.run_id,'pause');await f.repo.control(f.run_id,'resume')
            with pytest.raises(ValueError,match='TARGET_CONTROL_CHANGED'):
                async with c.transaction():await f.matcher.writer.ledger.fill_order(c,order.order_id,bar,previous_close=f.bars[-1].close)
        else:
            with pytest.raises(ValueError,match='OPEN_WAS_PAUSED' if issue=='paused_open' else 'QUANTITY_OR_PROTECTION_MISMATCH'):
                async with c.transaction():
                    await f.matcher.writer.accept(c,intent,account_id=f.account_id,source_type='QUANT_STRATEGY',source_id=str(target['target_id']),frozen=request)
    assert await f.pool.fetchval('select count(*) from trading.orders')==(1 if issue=='existing_order' else 0)
    assert await f.pool.fetchval('select count(*) from trading.fills')==0
