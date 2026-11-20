"""Actual ASGI commands and immutable model input, no external model network."""
import json
import httpx
from fastapi import FastAPI
from apps.api.src.routers.pa_workflows import router
from tests.integration.test_pa_execution import execution_case,auto_policy
from tests.integration.test_kafka_dispatch import dispatch_environment

async def test_pa_http_auto_scope_is_checked_before_data_and_model(execution_case,monkeypatch):
    f=execution_case;policy=await auto_policy(f)
    model={'origin':'DETERMINISTIC_FIXTURE','provider_id':'controlled-fixture','configuration_hash':'f'*64,'prompt_version':'pa-controlled-v1'}
    monkeypatch.setenv('WORKFLOW_B_MODEL_METADATA',json.dumps(model))
    app=FastAPI();app.state.pa_inputs=f.pa;app.include_router(router)
    payload={'account_id':f.account,'instrument_id':'EQUITY:CN.SSE:600519','objective':'受控 API 自动范围','quantity':100,'approval_mode':'AUTO','policy_id':policy}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://owned.test') as client:
        headers={'Idempotency-Key':'same-pa-http-request'}
        first=await client.post('/v1/pa-workflows',json=payload,headers=headers)
        second=await client.post('/v1/pa-workflows',json=payload,headers=headers)
        assert first.status_code==second.status_code==202
        assert first.json()==second.json()
        assert (await client.post('/v1/pa-workflows',json=payload|{'quantity':150},headers={'Idempotency-Key':'invalid-lot-http'})).status_code==422
        monkeypatch.setenv('WORKFLOW_B_MODEL_METADATA',json.dumps(model|{'configuration_hash':'e'*64}))
        bad=await client.post('/v1/pa-workflows',json=payload,headers={'Idempotency-Key':'invalid-pa-policy'})
        assert bad.status_code==409 and bad.json()['detail']=='PA_AUTO_POLICY_SCOPE_OR_QUALIFICATION'
        assert await f.pool.fetchval('select count(*) from pa.data_requests')==1
        assert await f.pool.fetchval('select count(*) from pa.model_calls')==0
        assert await f.pool.fetchval('select count(*) from trading.orders')==0

async def test_pa_snapshot_observation_is_stable_for_paid_stage_replay(execution_case):
    f=execution_case;identifier,_,_=await f.create()
    run,first=await f.pa.analysis_snapshot(identifier);_,second=await f.pa.analysis_snapshot(identifier)
    assert first.observed_at==second.observed_at==run['created_at']
    assert first.to_dict()==second.to_dict()
