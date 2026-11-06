"""Old Alpha outputs remain readable without any training or finalization."""
import json
from types import SimpleNamespace
from uuid import uuid4

from fastapi import FastAPI
import httpx
import pytest

from apps.api.src.dependencies import get_mvp_services
from apps.api.src.routers.mvp import router
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.factor_hub.application.postgres_research_service import PostgresResearchService


@pytest.mark.integration
async def test_legacy_alpha_get_cancel_and_restart_only_read_original_evidence(fresh_database_url, f1_fixture, tmp_path):
    def service():
        return PostgresResearchService(None, None, database_url=fresh_database_url,
            artifact_store=f1_fixture.store, snapshots=f1_fixture.snapshots)
    legacy = service()
    try:
        baseline = await legacy.create_factor_run('parquet_replay', f1_fixture.bars[0].instrument_id,
            CanonicalTimeframe.D1, 300, idempotency_key='alpha-history-parent-fixture')
        run_id = str(uuid4())
        archived = {**baseline, 'run_id': run_id, 'engine_id': 'alpha_master_rl_v1', 'state': 'RUNNING',
            'training': {'state': 'QUEUED'}, 'candidates': []}
        workspace = tmp_path / '旧 Alpha 目录'; workspace.mkdir()
        (workspace / 'progress.json').write_text(json.dumps({'state': 'SUCCEEDED', 'current_step': 24,
            'message': '旧工作目录已有结果，不属于独立验证'}), encoding='utf-8')
        (workspace / 'result.json').write_text(json.dumps({'state': 'SUCCEEDED', 'candidates': [
            {**baseline['candidates'][0], 'state': 'VALIDATED', 'validation_state': 'PASSED'}]}), encoding='utf-8')
        (workspace / 'worker.log').write_text(''.join(f'历史记录 {index}\n' for index in range(100)), encoding='utf-8')
        artifact = await legacy._store_json_artifact('factor_run', run_id, 'result', archived)
        pool = await legacy._get_pool()
        await pool.execute("""insert into factor.factor_runs(factor_run_id,tenant_id,idempotency_key,dataset_snapshot_id,
            search_profile_id,search_profile_revision,engine_id,state,worker_ref,checkpoint_artifact_id)
            select $2::uuid,tenant_id,'controlled-old-alpha',dataset_snapshot_id,search_profile_id,search_profile_revision,
            'alpha_master_rl_v1','RUNNING',$3,$4::uuid from factor.factor_runs where factor_run_id=$1::uuid""",
            baseline['run_id'], run_id, str(workspace), artifact.artifact_id)
        async def counts():
            return tuple([await pool.fetchval('select count(*) from ' + name) for name in (
                'factor.factor_runs', 'factor.factor_definitions', 'factor.factor_revisions',
                'factor.factor_validation_reports', 'core.artifacts', 'core.artifact_links', 'core.outbox_events')])
        before = await counts()
        app = FastAPI(); app.include_router(router)
        app.dependency_overrides[get_mvp_services] = lambda: SimpleNamespace(research=legacy)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://controlled-api') as client:
            response = await client.get('/v1/factor-runs/' + run_id)
            assert response.status_code == 200, response.text
            visible = response.json()['run']
            assert visible['state'] == 'RUNNING' and visible['candidates'] == []
            assert visible['training']['state'] == 'SUCCEEDED' and len(visible['training']['log_tail']) == 80
            assert visible['training']['log_tail'][0] == '历史记录 20'
            assert visible['legacy_runtime']['management'] == 'UNMANAGED'
            assert visible['legacy_runtime']['protocol_status'] == 'NOT_ENABLED'
            assert not visible['legacy_runtime']['can_resume'] and not visible['legacy_runtime']['can_cancel']
            assert (await client.get('/v1/factor-runs/active')).json()['run'] == visible
            assert (await client.post('/v1/factor-runs/' + run_id + '/cancel')).json()['run'] == visible
            assert (await client.get('/v1/factor-runs/' + baseline['run_id'])).json()['run'] == baseline
            rejected = await client.post('/v1/factor-runs', json={'provider_id': 'parquet_replay',
                'instrument_id': f1_fixture.bars[0].instrument_id, 'timeframe': '1d', 'bar_limit': 300,
                'engine_id': 'alpha_master_rl_v1', 'train_steps': 24})
            assert rejected.status_code == 409 and 'NOT_ENABLED' in rejected.text
        assert await counts() == before
        assert await pool.fetchval('select state from factor.factor_runs where factor_run_id=$1::uuid', run_id) == 'RUNNING'
        await legacy.close(); legacy = service(); pool = await legacy._get_pool()
        assert await legacy.get_run(run_id) == visible
        assert await legacy.get_active_factor_run() == visible
        assert await counts() == before
        # A completed archive is returned exactly; a local result file cannot
        # alter its scores, revisions or publication eligibility.
        completed = {**archived, 'state': 'COMPLETED', 'candidates': baseline['candidates']}
        await legacy._store_json_artifact('factor_run', run_id, 'result', completed)
        assert await legacy.get_run(run_id) == completed
        # Truncated, oversized or missing progress files stay readable as
        # unmanaged history, and never cause result.json to be imported.
        for value in ('{', 'x' * (256 * 1024 + 1), '{"state":"RUNNING","score":1e999}', '{"score":NaN}'):
            await legacy._store_json_artifact('factor_run', run_id, 'result', archived)
            (workspace / 'progress.json').write_text(value, encoding='utf-8')
            result = await legacy.get_run(run_id)
            assert result['state'] == 'RUNNING' and result['candidates'] == []
            assert result['training'] == archived['training']
        (workspace / 'progress.json').unlink()
        assert (await legacy.get_run(run_id))['legacy_runtime']['management'] == 'UNMANAGED'
        (workspace / 'progress.json').write_text('{"state":"FAILED","message":"原工作进程失败"}', encoding='utf-8')
        assert (await legacy.get_run(run_id))['state'] == 'FAILED'
        assert await pool.fetchval('select state from factor.factor_runs where factor_run_id=$1::uuid', run_id) == 'RUNNING'
    finally:
        await legacy.close()
