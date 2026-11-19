"""Operator read model must never become a grant or model-packet API."""
import json
import pytest
from fastapi import FastAPI
from httpx import ASGITransport,AsyncClient

from apps.api.src.routers.workflows import router
from platforms.workflow_hub.application.evidence import WorkflowEvidence
from platforms.workflow_hub.application.model_proposals import ProposalService
from platforms.workflow_hub.domain.contracts import WorkflowRequest
from platforms.workflow_hub.adapters.repository import WorkflowRepository
from platforms.shared.kernel.ids import new_uuid7
from tests.integration.test_kafka_dispatch import dispatch_environment
from tests.integration.test_workflow_paper_routing import bundle_routing
from tests.workflow_support import FixtureProposalProvider


async def test_http_empty_and_shared_budget_never_expose_authority(fresh_database_url):
    repo=WorkflowRepository(fresh_database_url)
    try:
        run=await repo.create(WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519'),'evidence-empty-root')
        service=ProposalService(repo,None,FixtureProposalProvider())
        await service.authorize(run['run_id'],'SECRET_OPERATOR_AUTHORITY_DO_NOT_EXPOSE',10)
        app=FastAPI();app.state.workflow_repository=repo;app.include_router(router)
        async with AsyncClient(transport=ASGITransport(app=app),base_url='http://test') as client:
            response=await client.get('/v1/quant-workflows/'+run['run_id']+'/evidence')
            assert response.status_code==200,response.text
            value=response.json()['evidence']
            assert value['budget']['authorized_cny']==10 and value['budget']['model_calls']==0
            assert value['reports']==[] and value['paper'] is None and value['range_delivery'] is None
            assert 'SECRET_OPERATOR' not in response.text and 'authority_key' not in response.text and 'prompt' not in response.text
            assert (await client.get('/v1/quant-workflows/'+new_uuid7()+'/evidence')).status_code==404
    finally:await repo.close()


async def test_paper_observations_are_separate_from_elapsed_and_financial_proof(bundle_routing):
    f=bundle_routing
    before=await f.pool.fetch('select * from trading.account_balances order by account_id,currency')
    value=await WorkflowEvidence(f.repo).get(f.run_id)
    assert value['paper']['orders']==0 and value['paper']['fills']==0
    assert value['paper']['recorded_sessions']==0
    assert value['paper_balance_status']=='OBSERVED_PG_BALANCE_NOT_A_NEW_RECONCILIATION'
    assert before==await f.pool.fetch('select * from trading.account_balances order by account_id,currency')
    assert 'prompt' not in json.dumps(value,default=str)
