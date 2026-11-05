import asyncio
import json
from pathlib import Path
from uuid import uuid4

import pytest

from apps.factor_mining_service.worker import preparation_environment
from apps.mvp_service.config import MvpResearchSettings
from platforms.factor_hub.adapters.mining_artifacts import MiningArtifacts
from platforms.factor_hub.adapters.postgres_mining_repository import PostgresMiningRepository
from platforms.factor_hub.application.mining_worker import MiningWorker
from platforms.factor_hub.domain.mining_contracts import MiningRequest


def worker(database_url,fixture,tmp_path):
    repository=PostgresMiningRepository(database_url)
    artifacts=MiningArtifacts(database_url,fixture.store)
    instance=MiningWorker(repository=repository,artifacts=artifacts,snapshots=fixture.snapshots,
        preparation_environment=preparation_environment(MvpResearchSettings(backend="postgres",database_url=database_url,artifact_local_dir=fixture.root)),
        directory=tmp_path/"processes",enabled=True)
    return instance,repository,artifacts


def config(snapshot,**changes):
    return MiningRequest.model_validate({"snapshot_id":snapshot["snapshot_id"],"research_series_id":"controlled-f1-pipeline",
        "templates":[{"kind":"MOMENTUM","parameters":{"window":[2,3]}}],**changes})


def logs(path):
    return [(str(file),file.read_text(encoding="utf-8",errors="replace")[-4000:]) for file in path.rglob("process.log")]


@pytest.mark.integration
async def test_default_five_templates_complete_all_eighteen_attempts(fresh_database_url,f1_fixture,tmp_path):
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    try:
        request=MiningRequest(snapshot_id=f1_fixture.snapshot['snapshot_id'],research_series_id='default-template-acceptance')
        run=await repository.create(request,'default-template-acceptance')
        assert await instance.run_once()
        completed=await repository.get(run['run_id'])
        assert completed['state']=='SUCCEEDED',(completed,logs(tmp_path))
        trials=await repository.trials(run['run_id'],limit=100)
        assert completed['trial_count']==trials['total']==18
        assert {item['summary_json']['kind'] for item in trials['items']}=={'MOMENTUM','EMA_SPREAD','MEAN_REVERSION','VOLATILITY','PRICE_VOLUME'}
        assert all(item['status'] not in {'STARTED','INTERRUPTED'} for item in trials['items'])
        assert completed['summary']['runtime_policy']=='owned-process-db-clock-admission-v3'
    finally:
        await repository.close()
        await artifacts.close()


@pytest.mark.integration
async def test_real_worker_pipeline_registers_consistent_factors_and_rejects_seen_holdout(fresh_database_url,f1_fixture,tmp_path):
    import asyncpg
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    connection=await asyncpg.connect(fresh_database_url)
    try:
        run=await repository.create(config(f1_fixture.snapshot),"pipeline-first")
        assert await instance.run_once()
        completed=await repository.get(run["run_id"])
        assert completed["state"]=="SUCCEEDED",(completed["error"],logs(tmp_path))
        assert completed["trial_count"]==2 and completed["summary"]["registered"]
        assert completed['resources']['maximum_rss_bytes']>0 and completed['resources']['elapsed_ms']>0
        assert completed['summary']['prepared_samples']['bars']==300
        assert completed['summary']['prepared_samples']['train']>=120
        assert completed["summary"]["validated_count"]>=1
        rows=await connection.fetch("""select fd.engine_id,fr.validation_origin,fr.validation_state,report.passed,
            report.report_scope,report.trial_count,t.factor_revision,fr.revision from factor.mining_trials t
            join factor.factor_revisions fr on fr.factor_id=t.factor_id and fr.revision=t.factor_revision
            join factor.factor_definitions fd on fd.factor_id=t.factor_id
            join factor.factor_validation_reports report on report.validation_id=t.validation_id where t.run_id=$1::uuid""",run["run_id"])
        assert rows and all(row["engine_id"]=="template_search_v1" and row["validation_origin"]=="F1_INDEPENDENT"
            and row["trial_count"]==2 and row["factor_revision"]==row["revision"] for row in rows)
        assert await connection.fetchval("select state from factor.holdout_accesses where run_id=$1::uuid",run["run_id"])=="READ"
        assert await connection.fetchval("select count(*) from core.outbox_events where aggregate_id=$1 and event_type='factor.mining.completed.v1'",run["run_id"])==1
        attempts=await connection.fetchrow("select maximum_rss_bytes,elapsed_ms from factor.mining_run_attempts where run_id=$1::uuid",run["run_id"])
        assert attempts["maximum_rss_bytes"]>0 and attempts["elapsed_ms"]>0
        before=await connection.fetchval("select count(*) from factor.factor_revisions")
        second=await repository.create(config(f1_fixture.snapshot,research_series_id="new-name-seen-holdout"),"pipeline-second")
        assert await instance.run_once()
        repeated=await repository.get(second["run_id"])
        assert repeated["state"]=="SUCCEEDED",(repeated,logs(tmp_path))
        assert repeated["summary"]["validated_count"]==0 and repeated["summary"]["independent_validation_state"]=="REJECTED"
        assert await connection.fetchval("select prior_seen from factor.holdout_accesses where run_id=$1::uuid",second["run_id"])
        assert await connection.fetchval("select count(*) from factor.factor_revisions")==before
        await repository.close()
        repository=PostgresMiningRepository(fresh_database_url)
        assert (await repository.get(run["run_id"]))["summary"]==completed["summary"]
        from platforms.factor_hub.application.postgres_research_service import PostgresResearchService
        from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
        legacy=PostgresResearchService(None,None,database_url=fresh_database_url,artifact_store=f1_fixture.store,snapshots=f1_fixture.snapshots)
        try:
            with pytest.raises(MiningConflict,match="explicit revision"):
                await legacy.publish_factor(completed["summary"]["registered"][0]["factor_id"])
            assert await connection.fetchval("select count(*) from factor.factor_publications")==0
        finally:
            await legacy.close()
    finally:
        await connection.close()
        await repository.close()
        await artifacts.close()


@pytest.mark.integration
async def test_missing_calendar_and_zero_candidates_do_not_access_holdout(fresh_database_url,f1_fixture,tmp_path):
    import asyncpg
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    connection=await asyncpg.connect(fresh_database_url)
    try:
        # Deliberately impossible selection threshold yields a successful zero-output study.
        run=await repository.create(config(f1_fixture.snapshot,validation={"minimum_abs_validation_ic":1}),"no-candidates")
        await instance.run_once()
        completed=await repository.get(run["run_id"])
        assert completed["state"]=="SUCCEEDED" and completed["summary"]["registered"]==[],(completed["error"],logs(tmp_path))
        assert await connection.fetchval("select count(*) from factor.holdout_accesses")==0
        await connection.execute("delete from market.market_calendar_sessions where calendar_id='CONTROLLED_F1'")
        failed=await repository.create(config(f1_fixture.snapshot),"missing-calendar")
        await instance.run_once()
        result=await repository.get(failed["run_id"])
        assert result["state"]=="FAILED" and result["error"]["reason"]=="INPUT_PREFLIGHT_FAILED",(result,logs(tmp_path))
        assert await connection.fetchval("select count(*) from factor.holdout_accesses")==0
    finally:
        await connection.close()
        await repository.close()
        await artifacts.close()


class SimulatedCrash(BaseException):
    pass


@pytest.mark.integration
@pytest.mark.parametrize("crash_stage",["SEARCHING","FREEZING","VALIDATING","FINALIZING"])
async def test_stage_checkpoints_resume_after_worker_crash(fresh_database_url,f1_fixture,tmp_path,monkeypatch,crash_stage):
    import asyncpg
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    connection=await asyncpg.connect(fresh_database_url)
    original=repository.checkpoint
    async def checkpoint(*args,**kwargs):
        await original(*args,**kwargs)
        if kwargs["stage"]==crash_stage:
            raise SimulatedCrash()
    monkeypatch.setattr(repository,"checkpoint",checkpoint)
    try:
        run=await repository.create(config(f1_fixture.snapshot),"checkpoint-"+crash_stage)
        with pytest.raises(SimulatedCrash):
            await instance.run_once()
        crashed=await repository.get(run["run_id"])
        assert crashed["stage"]==crash_stage and crashed["state"] in {"RUNNING","VALIDATING"}
        assert await connection.fetchval("select count(*) from factor.factor_revisions")==0
        await connection.execute("update factor.mining_runs set lease_until=now()-interval '1 second' where run_id=$1::uuid",run["run_id"])
        monkeypatch.setattr(repository,"checkpoint",original)
        await repository.close()
        replacement=PostgresMiningRepository(fresh_database_url)
        instance.repository=replacement
        repository=replacement
        assert await instance.run_once()
        resumed=await repository.get(run["run_id"])
        assert resumed["state"]=="SUCCEEDED",(resumed["error"],logs(tmp_path))
        assert resumed["attempt_count"]==2 and resumed["trial_count"]==2
        assert resumed["summary"]["validated_count"]>=1
        assert await connection.fetchval("select count(*) from factor.holdout_accesses")==1
        assert await connection.fetchval("select count(*) from factor.factor_runs where factor_run_id=$1::uuid",run["run_id"])==1
        assert await connection.fetchval("select count(*) from core.outbox_events where aggregate_id=$1 and event_type='factor.mining.completed.v1'",run["run_id"])==1
        if crash_stage!="SEARCHING":
            events=await repository.events(run["run_id"],limit=200)
            assert sum(event["type"]=="TRIAL_START" for event in events)==2
    finally:
        await connection.close()
        await repository.close()
        await artifacts.close()


@pytest.mark.integration
async def test_final_transaction_failure_cannot_leave_partial_factor_rows(fresh_database_url,f1_fixture,tmp_path,monkeypatch):
    import asyncpg
    from platforms.shared.adapters.postgres.outbox_repository import PostgresOutboxRepository
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    connection=await asyncpg.connect(fresh_database_url)
    async def fail_append(self,event,**kwargs):
        raise RuntimeError("controlled final transaction failure")
    monkeypatch.setattr(PostgresOutboxRepository,"append",fail_append)
    try:
        run=await repository.create(config(f1_fixture.snapshot),"atomic-finalization")
        await instance.run_once()
        result=await repository.get(run["run_id"])
        assert result["state"]=="FAILED" and result["error"]["error_class"]=="RuntimeError"
        for table in ("factor.factor_definitions","factor.factor_revisions","factor.factor_validation_reports","factor.factor_runs"):
            assert await connection.fetchval("select count(*) from "+table)==0
        assert not await connection.fetchval("select exists(select 1 from core.outbox_events where aggregate_id=$1)",run["run_id"])
        assert await connection.fetchval("select count(*) from core.artifacts where metadata->>'run_id'=$1",run["run_id"])>0
    finally:
        await connection.close()
        await repository.close()
        await artifacts.close()


@pytest.mark.integration
async def test_cancelled_worker_stops_before_holdout_and_registration(fresh_database_url,f1_fixture,tmp_path,monkeypatch):
    import asyncpg
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    connection=await asyncpg.connect(fresh_database_url)
    original=repository.checkpoint
    async def cancel_at_search(*args,**kwargs):
        await original(*args,**kwargs)
        if kwargs["stage"]=="SEARCHING":
            await repository.cancel(args[0])
    monkeypatch.setattr(repository,"checkpoint",cancel_at_search)
    try:
        run=await repository.create(config(f1_fixture.snapshot),"cancel-at-search")
        await instance.run_once()
        result=await repository.get(run["run_id"])
        assert result["state"]=="CANCELLED",result
        assert await connection.fetchval("select count(*) from factor.holdout_accesses")==0
        assert await connection.fetchval("select count(*) from factor.factor_revisions")==0
    finally:
        await connection.close()
        await repository.close()
        await artifacts.close()


@pytest.mark.integration
async def test_real_worker_enforces_shared_compute_deadline(fresh_database_url,f1_fixture,tmp_path):
    import asyncpg
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    connection=await asyncpg.connect(fresh_database_url)
    try:
        run=await repository.create(config(f1_fixture.snapshot,budget={"max_seconds":0.01}),"worker-wall-budget")
        await instance.run_once()
        result=await repository.get(run["run_id"])
        assert result["state"]=="BUDGET_EXHAUSTED" and result["error"]["reason"]=="WALL_TIME_LIMIT",result
        assert await connection.fetchval("select count(*) from factor.holdout_accesses")==0
        assert await connection.fetchval("select count(*) from factor.factor_revisions")==0
    finally:
        await connection.close()
        await repository.close()
        await artifacts.close()
