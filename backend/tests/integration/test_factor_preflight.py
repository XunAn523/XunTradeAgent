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


@pytest.mark.integration
async def test_legacy_history_is_lightweight_and_does_not_upgrade_validation(mined):
    from uuid import uuid4
    library,_,_,run,_=mined
    listed=await library.repository.list()
    assert listed['items'][0]['research_series_id']=='library-fixture'
    assert 'request' not in listed['items'][0]
    pool=await library.repository.pool()
    legacy_run,legacy_factor=str(uuid4()),str(uuid4())
    await pool.execute("""insert into factor.factor_runs(factor_run_id,tenant_id,idempotency_key,dataset_snapshot_id,
        search_profile_id,search_profile_revision,engine_id,state)
        select $2::uuid,tenant_id,'legacy-history-fixture',dataset_snapshot_id,search_profile_id,search_profile_revision,
        'deterministic_baseline_v1','SUCCEEDED' from factor.factor_runs where factor_run_id=$1::uuid""",run['run_id'],legacy_run)
    await pool.execute("""insert into factor.factor_definitions(factor_id,tenant_id,canonical_name,formula_hash,formula_tokens,
        formula_text,family,created_from_run_id,engine_id) select $2::uuid,tenant_id,'LEGACY_FIXTURE',$3,'{}'::jsonb,
        'legacy SMA(2)','trend',factor_run_id,'deterministic_baseline_v1' from factor.factor_runs where factor_run_id=$1::uuid""",legacy_run,legacy_factor,'a'*64)
    await pool.execute("""insert into factor.factor_revisions(factor_id,revision,dataset_snapshot_id,search_profile_id,search_profile_revision,
        state,formula_tokens,metrics,validation_state,validation_origin) select $2::uuid,1,dataset_snapshot_id,search_profile_id,
        search_profile_revision,'VALIDATED','{}'::jsonb,'{}'::jsonb,'PASSED','LEGACY' from factor.factor_runs where factor_run_id=$1::uuid""",legacy_run,legacy_factor)
    result=await library.legacy_history()
    assert result['total_runs']==1 and result['total_factors']==1
    assert result['runs'][0]['run_id']==legacy_run
    factor=result['factors'][0]
    assert factor['factor_id']==legacy_factor and factor['validation_state']=='PASSED' and factor['validation_origin']=='LEGACY'
    assert not factor['can_publish_formal'] and 'values' not in json.dumps(result) and 'metrics' not in factor
    assert (await library.inspect(legacy_factor,1))['can_publish'] is False
