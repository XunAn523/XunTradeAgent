"""Controlled financial prerequisites test selection, not research qualification."""
import asyncio
import json

import pytest
import pytest_asyncio

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.application.paper_versions import PaperVersions
from tests.integration.test_kafka_dispatch import dispatch_environment
from tests.workflow_paper_support import financial_account


@pytest_asyncio.fixture
async def family(dispatch_environment,f1_fixture,monkeypatch):
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1');monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper')
    parent=await financial_account(f1_fixture,key='version-parent')
    child=await financial_account(f1_fixture,key='version-child')
    pool=await parent.repo.pool()
    result=await pool.fetchval('select independent_result_id from workflow.bundle_qualifications where run_id=$1::uuid',parent.run_id)
    body={'fixture':'CONTROLLED_VERSION_HANDOFF_NOT_ACTUAL_RUNTIME'}
    await pool.execute('''insert into workflow.runtime_successors(parent_run_id,child_run_id,contrast_result_id,body,body_hash)
        values($1::uuid,$2::uuid,$3,$4::jsonb,$5)''',parent.run_id,child.run_id,result,json.dumps(body),canonical_hash(body))
    try:yield parent,child,pool,PaperVersions(parent.repo)
    finally:await parent.repo.close();await child.repo.close()


async def test_explicit_promote_and_rollback_preserve_cash_and_immutable_packages(family):
    parent,child,pool,service=family
    before=await pool.fetch('select * from trading.account_balances order by account_id,currency')
    packages=await pool.fetch('select * from workflow.strategy_bundles order by bundle_id')
    result=await service.execute(child.run_id,'promote','version-promote-one')
    assert result==await service.execute(child.run_id,'promote','version-promote-one')
    assert result['active_run_id']==child.run_id and result['revision']==1 and not result['live_qualified']
    assert await pool.fetchval('select state from workflow.paper_bindings where run_id=$1::uuid',parent.run_id)=='PAUSED'
    assert await pool.fetchval('select state from workflow.paper_bindings where run_id=$1::uuid',child.run_id)=='ACTIVE'
    assert (await service.get(parent.run_id))['active_run_id']==child.run_id
    reverted=await service.execute(parent.run_id,'rollback','version-rollback-one')
    assert reverted['active_run_id']==parent.run_id and reverted['revision']==2
    assert before==await pool.fetch('select * from trading.account_balances order by account_id,currency')
    assert packages==await pool.fetch('select * from workflow.strategy_bundles order by bundle_id')
    assert await pool.fetchval('select count(*) from workflow.paper_binding_commands')==4
    assert await pool.fetchval('select count(*) from trading.orders')==0


async def test_concurrent_duplicate_switch_is_one_command_and_new_resume_boundary(family):
    parent,child,pool,service=family
    async with asyncio.timeout(15):
        results=await asyncio.gather(*(service.execute(child.run_id,'promote','version-concurrent-one') for _ in range(6)))
    assert len({row['command_id'] for row in results})==1
    assert await pool.fetchval('select count(*) from workflow.paper_version_commands')==1
    assert await pool.fetchval("select count(*) from workflow.paper_binding_commands where binding_id=$1::uuid and action='RESUME' and state_changed",child.binding_id)==1
    with pytest.raises(ValueError,match='different parameters'):
        await service.execute(parent.run_id,'rollback','version-concurrent-one')


@pytest.mark.parametrize('fault',['cash','reserved','revoked','parent_paused','disabled','position'])
async def test_switch_rejects_unreconciled_or_unauthorized_state_without_partial_pause(family,fault,monkeypatch):
    parent,child,pool,service=family
    if fault=='cash':await pool.execute('update trading.account_balances set available_cash=available_cash+1 where account_id=$1::uuid',parent.account_id)
    elif fault=='reserved':await pool.execute('update trading.account_balances set reserved_cash=1 where account_id=$1::uuid',child.account_id)
    elif fault=='revoked':await pool.execute("insert into workflow.bundle_revocations(revocation_id,bundle_id,reason) select gen_random_uuid(),bundle_id,'CONTROLLED_REVOCATION' from workflow.paper_bindings where run_id=$1::uuid",child.run_id)
    elif fault=='parent_paused':await pool.execute("update workflow.runs set state='PAUSED' where run_id=$1::uuid",child.run_id)
    elif fault=='disabled':monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','0')
    else:await pool.execute("""insert into trading.positions(account_id,instrument_id,net_quantity,average_open_price,realized_pnl)
        values($1::uuid,'EQUITY:CN.SSE:600519',100,10,0)""",parent.account_id)
    with pytest.raises(ValueError):await service.execute(child.run_id,'promote','version-reject-'+fault)
    assert await pool.fetchval('select count(*) from workflow.paper_version_commands')==0
    assert await pool.fetchval('select count(*) from workflow.paper_version_lineages')==0
    assert await pool.fetchval('select state from workflow.paper_bindings where run_id=$1::uuid',parent.run_id)=='ACTIVE'


async def test_http_version_command_is_explicit_and_ignores_no_client_qualification(family):
    import httpx
    from apps.api.src.main import create_app
    from apps.api.src.routers.workflows import repository
    parent,child,pool,service=family
    app=create_app();app.dependency_overrides[repository]=lambda:parent.repo
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://controlled') as client:
        missing=await client.post(f'/v1/quant-workflows/{child.run_id}/paper-version/promote')
        assert missing.status_code==422
        response=await client.post(f'/v1/quant-workflows/{child.run_id}/paper-version/promote',headers={'Idempotency-Key':'http-version-promote'})
        assert response.status_code==200 and response.json()['command']['active_run_id']==child.run_id
        assert not response.json()['command']['live_qualified']


async def test_controlled_parent_cannot_switch_to_a_wall_clock_scope(family,f1_fixture):
    parent,child,pool,service=family
    other=await financial_account(f1_fixture,key='version-other-clock',clock_evidence='WALL_CLOCK_ONLY')
    try:
        # A separate test lineage avoids changing the retained child relation.
        body={'fixture':'CONTROLLED_CLOCK_COMPATIBILITY_TEST'}
        result=await pool.fetchval('select independent_result_id from workflow.bundle_qualifications where run_id=$1::uuid',child.run_id)
        await pool.execute('''insert into workflow.runtime_successors(parent_run_id,child_run_id,contrast_result_id,body,body_hash)
            values($1::uuid,$2::uuid,$3,$4::jsonb,$5)''',child.run_id,other.run_id,result,json.dumps(body),canonical_hash(body))
        await service.execute(child.run_id,'promote','version-before-clock-test')
        with pytest.raises(ValueError,match='clock scope'):
            await service.execute(other.run_id,'promote','version-reject-clock')
        assert (await service.get(parent.run_id))['active_run_id']==child.run_id
        assert await pool.fetchval('select count(*) from workflow.paper_version_commands')==1
    finally:await other.repo.close()
