import json

import pytest

from apps.factor_mining_service.worker import preparation_environment
from apps.mvp_service.config import MvpResearchSettings
from platforms.factor_hub.adapters.postgres_mining_repository import PostgresMiningRepository
from platforms.factor_hub.application.preflight_service import FactorPreflightService
from platforms.factor_hub.domain.mining_contracts import MiningRequest
from tests.integration.test_factor_library import mined


def service(repo,fixture,tmp_path):
    return FactorPreflightService(repo,environment=preparation_environment(MvpResearchSettings(
        backend="postgres",database_url=repo._database_url,artifact_local_dir=fixture.root)),directory=tmp_path/"preflight")


@pytest.mark.integration
async def test_exact_config_preflight_has_no_labels_and_creates_no_trials(fresh_database_url,f1_fixture,tmp_path):
    from apps.factor_mining_service.bootstrap import FactorMiningServices
    from apps.api.src.main import create_app
    from apps.api.src.dependencies import get_factor_mining_services
    import httpx
    repo=PostgresMiningRepository(fresh_database_url)
    preflight=service(repo,f1_fixture,tmp_path)
    try:
        request=MiningRequest(snapshot_id=f1_fixture.snapshot["snapshot_id"],research_series_id="preflight-only")
        async with preflight.guard:
            assert (await preflight.inspect(request))['reason']=='PREFLIGHT_BUSY'
        app=create_app()
        app.dependency_overrides[get_factor_mining_services]=lambda:FactorMiningServices(repo,f1_fixture.snapshots,fresh_database_url,True,None,preflight)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://test") as client:
            response=await client.post('/v1/factor-mining/preflight',json=request.canonical())
            assert response.status_code==200,response.text
            first=response.json()
            assert first['state']=='READY' and first['can_create'] and not first['contains_label_values']
            assert first['snapshot']['snapshot_hash']==f1_fixture.snapshot['snapshot_hash']
            assert '"label":' not in json.dumps(first) and '"samples":' not in json.dumps(first)
            assert first['frozen_request']['snapshot_id']==f1_fixture.snapshot['snapshot_id'] and first['frozen_request']['source'] is None
            assert list((tmp_path/'preflight').iterdir())==[]
            changed={**request.canonical(),'split':{**request.split.model_dump(),'horizon':3}}
            second=(await client.post('/v1/factor-mining/preflight',json=changed)).json()
            assert second['preflight']['protocol_hash']!=first['preflight']['protocol_hash']
            assert second['preflight']['segments']['holdout']['effective_samples']<first['preflight']['segments']['holdout']['effective_samples']
            pool=await repo.pool()
            assert await pool.fetchval('select count(*) from factor.mining_runs')==0
            assert await pool.fetchval('select count(*) from factor.holdout_accesses')==0
            await pool.execute("update market.data_profiles set allow_research=false where provider_id='parquet_replay'")
            assert (await client.post('/v1/factor-mining/preflight',json=request.canonical())).status_code==403
    finally:
        await repo.close()


@pytest.mark.integration
async def test_preflight_warns_about_already_exposed_holdout(fresh_database_url,f1_fixture,tmp_path,mined):
    library,_,config,_,_=mined
    result=await service(library.repository,f1_fixture,tmp_path).inspect(config)
    assert result['state']=='READY' and not result['can_create']
    assert result['warnings']==['HOLDOUT_PREVIOUSLY_SEEN']
