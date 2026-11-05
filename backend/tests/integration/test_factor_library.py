import asyncio
from dataclasses import replace
from datetime import datetime,timedelta
from pathlib import Path
from uuid import uuid4

import pytest
import pytest_asyncio

from apps.factor_mining_service.worker import preparation_environment
from apps.mvp_service.config import MvpResearchSettings
from platforms.factor_hub.adapters.mining_artifacts import MiningArtifacts
from platforms.factor_hub.adapters.postgres_mining_repository import PostgresMiningRepository,MiningConflict
from platforms.factor_hub.application.factor_library import FactorLibrary
from platforms.factor_hub.application.mining_worker import MiningWorker
from platforms.factor_hub.domain.mining_contracts import MiningRequest,PublishRevision


@pytest_asyncio.fixture
async def mined(fresh_database_url,f1_fixture,tmp_path):
    repository=PostgresMiningRepository(fresh_database_url)
    artifacts=MiningArtifacts(fresh_database_url,f1_fixture.store)
    worker=MiningWorker(repository=repository,artifacts=artifacts,snapshots=f1_fixture.snapshots,enabled=True,
        preparation_environment=preparation_environment(MvpResearchSettings(backend="postgres",database_url=fresh_database_url,artifact_local_dir=f1_fixture.root)),
        directory=tmp_path/"processes")
    config=MiningRequest(snapshot_id=f1_fixture.snapshot["snapshot_id"],research_series_id="library-fixture",
        templates=({"kind":"MOMENTUM","parameters":{"window":[2,3]}},))
    try:
        run=await repository.create(config,"library-fixture-run")
        await worker.run_once()
        run=await repository.get(run["run_id"])
        assert run["state"]=="SUCCEEDED" and run["summary"]["validated_count"]>=1,run
        reference=next(item for item in run["summary"]["registered"] if item["passed"])
        yield FactorLibrary(repository,artifacts,f1_fixture.snapshots),worker,config,run,PublishRevision(**{key:reference[key] for key in ("factor_id","revision","validation_report_id")})
    finally:
        await artifacts.close()
        await repository.close()


@pytest.mark.integration
async def test_exact_publication_idempotence_new_revision_and_causal_replay(fresh_database_url,f1_fixture,tmp_path,mined):
    import asyncpg
    from platforms.data_hub.application.snapshot_service import SnapshotRequest
    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
    library,worker,config,run,request=mined
    connection=await asyncpg.connect(fresh_database_url)
    try:
        receipts=await asyncio.gather(*(library.publish(request,"same-publication-key") for _ in range(4)))
        assert len({item["publication_id"] for item in receipts})==1
        assert receipts[0]["factor_revision"]==request.revision and receipts[0]["validation_id"]==str(request.validation_report_id)
        assert (await library.publish(request,"another-publication-key"))["publication_id"]==receipts[0]["publication_id"]
        with pytest.raises(MiningConflict,match="different factor publication"):
            await library.publish(request.model_copy(update={"revision":request.revision+1}),"same-publication-key")
        assert await connection.fetchval("select count(*) from factor.factor_publications")==1
        assert await connection.fetchval("select count(*) from core.outbox_events where event_type='factor.revision.published.v1'")==1
        detail=await library.inspect(str(request.factor_id),request.revision)
        assert detail["can_publish"] and detail["publication_state"]=="PUBLISHED"
        evaluated=await library.evaluate(str(request.factor_id),request.revision,snapshot_id=f1_fixture.snapshot["snapshot_id"])
        metrics=detail["revision_metrics"]
        original=await library.artifacts.get(metrics["values_artifact_id"],run_id=run["run_id"],request_hash=run["request_hash"])
        assert evaluated["values"]==original["values"] and len(evaluated["values"])==300
        partial=await library.evaluate(str(request.factor_id),request.revision,snapshot_id=f1_fixture.snapshot["snapshot_id"],as_of=f1_fixture.bars[100].close_time)
        assert partial["values"]==evaluated["values"][:101]
        # A second actual study uses a disjoint, explicitly registered earlier fixture interval.
        bars=tuple(replace(bar,open_time=bar.open_time-timedelta(days=364),close_time=bar.close_time-timedelta(days=364)) for bar in f1_fixture.bars)
        await connection.execute("update market.market_calendars set effective_from='2024-01-01' where calendar_id='CONTROLLED_F1'")
        await connection.executemany("""insert into market.market_calendar_sessions(calendar_id,calendar_version,trading_date,
            session_no,open_at,close_at,is_trading_day) values ('CONTROLLED_F1','v1',$1,1,$2,$3,true) on conflict do nothing""",
            [(bar.open_time.date(),bar.open_time,bar.close_time) for bar in bars])
        from types import SimpleNamespace
        f1_fixture.snapshots._query_bars.execute.return_value=SimpleNamespace(bars=bars)
        second_snapshot=await f1_fixture.snapshots.create(SnapshotRequest("parquet_replay",bars[0].instrument_id,CanonicalTimeframe.D1,
            min_bars=300,max_bars=300),idempotency_key="second-disjoint-fixture")
        second=await worker.repository.create(MiningRequest.model_validate({**config.canonical(),"snapshot_id":second_snapshot["snapshot_id"],
            "research_series_id":"disjoint-library-study"}),"disjoint-library-study")
        await worker.run_once()
        second=await worker.repository.get(second["run_id"])
        assert second["state"]=="SUCCEEDED" and second["summary"]["validated_count"]>=1,second
        repeated=next(item for item in second["summary"]["registered"] if item["factor_id"]==str(request.factor_id))
        assert repeated["revision"]==request.revision+1
        assert (await library.publish(request,"old-revision-after-new-study"))["factor_revision"]==request.revision
        assert await connection.fetchval("select state from factor.factor_revisions where factor_id=$1::uuid and revision=$2",str(request.factor_id),repeated["revision"])=="VALIDATED"
        assert (await library.list(limit=1))["total"]>=2
        await library.repository.close()
        await library.artifacts.close()
        restarted=FactorLibrary(PostgresMiningRepository(fresh_database_url),MiningArtifacts(fresh_database_url,f1_fixture.store),f1_fixture.snapshots)
        try:
            replayed=await restarted.evaluate(str(request.factor_id),request.revision,snapshot_id=f1_fixture.snapshot["snapshot_id"])
            assert replayed==evaluated
        finally:
            await restarted.repository.close()
            await restarted.artifacts.close()
    finally:
        await connection.close()


@pytest.mark.integration
async def test_publication_refuses_missing_failed_incompatible_and_corrupted_evidence(fresh_database_url,mined):
    import asyncpg
    from urllib.parse import urlparse
    from urllib.request import url2pathname
    from platforms.shared.kernel.errors import AgentSnapshotHashMismatchError
    library,worker,config,run,request=mined
    connection=await asyncpg.connect(fresh_database_url)
    try:
        with pytest.raises(MiningConflict):
            await library.publish(request.model_copy(update={"validation_report_id":uuid4()}),"missing-report")
        for column,invalid in (("passed",False),("report_scope","TECHNICAL_TEST"),("protocol_version","unknown")):
            original=await connection.fetchval(f"select {column} from factor.factor_validation_reports where validation_id=$1::uuid",str(request.validation_report_id))
            await connection.execute(f"update factor.factor_validation_reports set {column}=$2 where validation_id=$1::uuid",str(request.validation_report_id),invalid)
            with pytest.raises(MiningConflict):
                await library.publish(request,"reject-"+column)
            await connection.execute(f"update factor.factor_validation_reports set {column}=$2 where validation_id=$1::uuid",str(request.validation_report_id),original)
        await connection.execute("update factor.factor_definitions set evaluator_version='unknown' where factor_id=$1::uuid",str(request.factor_id))
        with pytest.raises(MiningConflict):
            await library.publish(request,"unknown-evaluator")
        await connection.execute("update factor.factor_definitions set evaluator_version='template-evaluator-v1' where factor_id=$1::uuid",str(request.factor_id))
        detail=await library.inspect(str(request.factor_id),request.revision)
        artifact=await library.artifacts._catalog.find(detail["report_artifact_id"])
        Path(url2pathname(urlparse(artifact.uri).path)).write_text("damaged independent report")
        with pytest.raises(AgentSnapshotHashMismatchError):
            await library.publish(request,"corrupt-report")
        assert not (await library.inspect(str(request.factor_id),request.revision))["can_publish"]
        assert await connection.fetchval("select count(*) from factor.factor_publications")==0
    finally:
        await connection.close()


@pytest.mark.integration
async def test_current_rights_block_new_publish_and_evaluation_but_keep_history(fresh_database_url,f1_fixture,mined):
    import asyncpg
    from platforms.data_hub.domain.data_use import DataUseDeniedError
    library,worker,config,run,request=mined
    connection=await asyncpg.connect(fresh_database_url)
    try:
        await library.publish(request,"publish-before-rights-change")
        await connection.execute("update market.data_profiles set allow_research=false where data_profile_id=$1::uuid",f1_fixture.snapshot["provenance"]["data_use"]["data_profile_id"])
        with pytest.raises(DataUseDeniedError):
            await library.publish(request,"new-publish-after-rights-change")
        with pytest.raises(DataUseDeniedError):
            await library.evaluate(str(request.factor_id),request.revision,snapshot_id=f1_fixture.snapshot["snapshot_id"])
        assert (await library.list())["items"]
        assert not (await library.inspect(str(request.factor_id),request.revision))["can_publish"]
        assert (await library.publish(request,"publish-before-rights-change"))["state"]=="PUBLISHED"
    finally:
        await connection.close()


@pytest.mark.integration
async def test_library_api_summary_lazy_details_publication_and_restart(fresh_database_url,f1_fixture,mined,monkeypatch):
    import httpx
    from apps.api.src.main import create_app
    _,_,_,run,request=mined
    monkeypatch.setenv("DATABASE_URL",fresh_database_url)
    monkeypatch.setenv("MVP_RESEARCH_BACKEND","postgres")
    monkeypatch.setenv("FACTOR_MINING_ENABLED","1")
    monkeypatch.setenv("ARTIFACT_LOCAL_DIR",str(f1_fixture.root))
    prefix="/v1/factor-mining"
    factor_url=f"{prefix}/factors/{request.factor_id}/revisions/{request.revision}"
    app=create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://test") as client:
            listed=await client.get(prefix+"/factors?limit=1")
            assert listed.status_code==200 and listed.json()["total"]>=1
            assert "report_metrics" not in listed.json()["items"][0]
            detail=await client.get(factor_url)
            assert detail.status_code==200 and detail.json()["factor"]["can_publish"]
            trials=await client.get(f"{prefix}/runs/{run['run_id']}/trials?limit=1")
            assert trials.status_code==200 and trials.json()["total"]==2
            assert "selection_summary" in trials.json()["items"][0]["summary_json"]
            trial=await client.get(f"{prefix}/runs/{run['run_id']}/trials/1")
            assert trial.status_code==200 and "values" not in trial.json()["trial"]
            series=await client.get(f"{prefix}/runs/{run['run_id']}/trials/1?include_series=true")
            assert "values" in series.json()["trial"]
            published=await client.post(prefix+"/publications",json=request.model_dump(mode="json"),headers={"Idempotency-Key":"api-explicit-publication"})
            assert published.status_code==200 and published.json()["publication"]["factor_revision"]==request.revision
            evaluated=await client.post(factor_url+"/evaluate",json={"snapshot_id":f1_fixture.snapshot["snapshot_id"]})
            assert evaluated.status_code==200 and len(evaluated.json()["evaluation"]["values"])==300
            app.state.factor_mining_services.enabled=False
            assert not (await client.get(factor_url)).json()["factor"]["can_publish"]
            assert (await client.post(prefix+"/publications",json=request.model_dump(mode="json"),headers={"Idempotency-Key":"disabled-publication"})).status_code==409
    restarted=create_app()
    async with restarted.router.lifespan_context(restarted):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=restarted),base_url="http://test") as client:
            assert (await client.get(factor_url)).json()["factor"]["publication_state"]=="PUBLISHED"
            replayed=await client.post(factor_url+"/evaluate",json={"snapshot_id":f1_fixture.snapshot["snapshot_id"]})
            assert replayed.json()==evaluated.json()


@pytest.mark.integration
async def test_user_dsl_freezes_published_factor_and_protects_referenced_revision(fresh_database_url,f1_fixture,mined):
    import asyncpg
    from apps.api.tests.test_user_strategy_authoring_api import _source
    from platforms.strategy_hub.application.authoring_service import PostgresUserStrategyAuthoringService
    from platforms.strategy_hub.application.runtime_service import UserStrategyRuntimeService
    library,worker,config,run,request=mined
    authoring=PostgresUserStrategyAuthoringService(fresh_database_url,factor_library=library)
    runtime=UserStrategyRuntimeService(database_url=fresh_database_url,authoring=authoring,snapshots=f1_fixture.snapshots,factor_library=library)
    connection=await asyncpg.connect(fresh_database_url)
    profile=f1_fixture.snapshot["provenance"]["data_use"]["data_profile_id"]
    text=_source().replace("EQUITY:SSE:600519","EQUITY:CN.SSE:600519").replace("development-profile",profile)
    text=text.replace('inputs={"ema_fast": 6, "ema_slow": 20}',"inputs="+repr({"factors":{"alpha":{"factor_id":str(request.factor_id),"revision":request.revision}}}))
    text=text.replace("ctx.close > ctx.ema(20)","ctx.factor('alpha') > -1").replace("ctx.close < ctx.ema(20)","ctx.factor('alpha') < -1")
    try:
        strategy_id=(await authoring.create("F1 factor reference"))["strategy_id"]
        await authoring.save_draft(strategy_id,text)
        assert (await authoring.validate(strategy_id))["draft"]["validation_state"]=="VALIDATED"
        with pytest.raises(MiningConflict,match="explicitly published"):
            await authoring.publish(strategy_id)
        await library.publish(request,"factor-before-strategy-binding")
        published=await authoring.publish(strategy_id)
        frozen=published["revisions"][0]["canonical_definition"]["runtime_contract"]["factor_references"]["alpha"]
        assert frozen["factor_id"]==str(request.factor_id) and frozen["revision"]==request.revision
        assert await connection.fetchval("select count(*) from strategy.user_strategy_factor_references where strategy_id=$1::uuid",strategy_id)==1
        references=await library.references(str(request.factor_id),request.revision,limit=1)
        assert references['total']==1 and references['items'][0]['strategy_id']==strategy_id
        assert references['items'][0]['strategy_revision']==1 and references['items'][0]['alias']=='alpha'
        assert not (await library.references(str(request.factor_id),request.revision,offset=1))['items']
        inputs={"snapshot_id":f1_fixture.snapshot["snapshot_id"],"as_of":f1_fixture.bars[100].close_time,
            "position":{"context_id":"research","version":"v1","quantity":0,"cash":100000}}
        first=await runtime.evaluate(strategy_id,1,**inputs,idempotency_key="fixed-factor-runtime")
        raw=await library.evaluate(str(request.factor_id),request.revision,snapshot_id=inputs["snapshot_id"],as_of=inputs["as_of"])
        assert first["result"]["state"]=="SUCCEEDED" and first["result"]["target_exposure"]==0.2
        assert first["result"]["factor_context"]["alpha"]==raw["values"][-1] and first["result"]["order_quantity"] is None
        assert first["input"]["factor_references"]["alpha"]==frozen
        from decimal import Decimal
        from types import SimpleNamespace
        changed=tuple(replace(bar,open=bar.open+Decimal('0.5'),high=bar.high+Decimal('0.5'),low=bar.low+Decimal('0.5'),close=bar.close+Decimal('0.5'))
            if index>100 else bar for index,bar in enumerate(f1_fixture.bars))
        f1_fixture.snapshots._query_bars.execute.return_value=SimpleNamespace(bars=changed)
        from platforms.data_hub.application.snapshot_service import SnapshotRequest
        from platforms.data_hub.domain.timeframe import CanonicalTimeframe
        future=await f1_fixture.snapshots.create(SnapshotRequest('parquet_replay',changed[0].instrument_id,CanonicalTimeframe.D1,min_bars=300,max_bars=300),
            idempotency_key='factor-context-changed-future')
        causal=await runtime.evaluate(strategy_id,1,**{**inputs,'snapshot_id':future['snapshot_id']},idempotency_key='factor-context-causal')
        assert all(causal['result'][field]==first['result'][field] for field in ('factor_context','rules','action','target_exposure'))
        warmup=await runtime.evaluate(strategy_id,1,**{**inputs,"as_of":f1_fixture.bars[0].close_time},idempotency_key="factor-warmup-context")
        assert warmup["result"]["reason"]=="FACTOR_VALUE_UNAVAILABLE"
        await authoring.save_draft(strategy_id,"invalid replacement draft")
        assert await runtime.evaluate(strategy_id,1,**inputs,idempotency_key="fixed-factor-runtime")==first
        with pytest.raises(MiningConflict,match="referenced by a strategy"):
            await library.revoke(str(request.factor_id),request.revision,reason="test reference protection",key="cannot-revoke-reference")
        from platforms.factor_hub.application.postgres_research_service import PostgresResearchService
        legacy=PostgresResearchService(None,None,database_url=fresh_database_url,artifact_store=f1_fixture.store,snapshots=f1_fixture.snapshots)
        try:
            with pytest.raises(MiningConflict,match="explicit revision"):
                await legacy.delete_factor(str(request.factor_id))
        finally:
            await legacy.close()
        await authoring.set_state(strategy_id,"ARCHIVED")
        assert (await library.references(str(request.factor_id),request.revision))['items'][0]['state']=='ARCHIVED'
        with pytest.raises(MiningConflict,match="referenced by a strategy"):
            await library.revoke(str(request.factor_id),request.revision,reason="preserve archived history",key="cannot-revoke-archived")
        assert await connection.fetchval("select count(*) from trading.orders")==0
        await runtime.close()
        runtime=UserStrategyRuntimeService(database_url=fresh_database_url,authoring=authoring,snapshots=f1_fixture.snapshots,factor_library=library)
        assert await runtime.get(first["run_id"])==first
    finally:
        await connection.close()
        await runtime.close()
        await authoring.close()


@pytest.mark.integration
async def test_unreferenced_revision_revocation_is_idempotent_and_preserves_evidence(fresh_database_url,mined):
    library,worker,config,run,request=mined
    await library.publish(request,"publish-unreferenced")
    first=await library.revoke(str(request.factor_id),request.revision,reason="retire research revision",key="revoke-unreferenced")
    assert await library.revoke(str(request.factor_id),request.revision,reason="retire research revision",key="revoke-unreferenced")==first
    with pytest.raises(MiningConflict,match="another factor revocation"):
        await library.revoke(str(request.factor_id),request.revision,reason="changed",key="revoke-unreferenced")
    detail=await library.inspect(str(request.factor_id),request.revision)
    assert detail["state"]=="REVOKED" and detail["report_metrics"] and not detail["can_publish"]
    with pytest.raises(MiningConflict,match="explicitly published"):
        await library.load_reference(str(request.factor_id),request.revision)
    with pytest.raises(MiningConflict):
        await library.publish(request,"cannot-republish-revoked")
    pool=await library.repository.pool()
    assert await pool.fetchval("select count(*) from core.outbox_events where event_type='factor.revision.revoked.v1'")==1


@pytest.mark.integration
async def test_revocation_between_reference_resolution_and_binding_cannot_publish_strategy(fresh_database_url,f1_fixture,mined,monkeypatch):
    from apps.api.tests.test_user_strategy_authoring_api import _source
    from platforms.strategy_hub.application.authoring_service import PostgresUserStrategyAuthoringService
    library,worker,config,run,request=mined
    await library.publish(request,"publish-racing-reference")
    authoring=PostgresUserStrategyAuthoringService(fresh_database_url,factor_library=library)
    text=_source().replace('EQUITY:SSE:600519','EQUITY:CN.SSE:600519').replace('development-profile',f1_fixture.snapshot['provenance']['data_use']['data_profile_id'])
    text=text.replace('inputs={"ema_fast": 6, "ema_slow": 20}',"inputs="+repr({'factors':{'alpha':{'factor_id':str(request.factor_id),'revision':request.revision}}}))
    resolve=library.load_reference
    async def resolve_then_revoke(*args):
        value=await resolve(*args)
        await library.revoke(str(request.factor_id),request.revision,reason="race before binding",key="revoke-before-binding")
        return value
    try:
        strategy_id=(await authoring.create('Concurrent factor revocation'))['strategy_id']
        await authoring.save_draft(strategy_id,text)
        await authoring.validate(strategy_id)
        monkeypatch.setattr(library,'load_reference',resolve_then_revoke)
        with pytest.raises(ValueError,match='revoked or changed'):
            await authoring.publish(strategy_id)
        assert (await authoring.get(strategy_id))['revisions']==[]
        pool=await library.repository.pool()
        assert await pool.fetchval('select count(*) from strategy.user_strategy_factor_references')==0
    finally:
        await authoring.close()


@pytest.mark.browser
@pytest.mark.integration
async def test_browser_displays_fixed_factor_values_and_history_after_api_restart(fresh_database_url,f1_fixture,mined):
    import os
    import httpx
    from playwright.async_api import async_playwright,expect
    from tests.browser_runtime import browser_app
    from apps.api.tests.test_user_strategy_authoring_api import _source
    _,_,_,run,request=mined
    artifacts=Path(__file__).resolve().parents[2]/"var/validation/s04"
    async with browser_app(fresh_database_url,f1_fixture.root,artifacts) as app:
        async with httpx.AsyncClient(base_url=app.api_url,trust_env=False) as client:
            response=await client.post("/v1/factor-mining/publications",json=request.model_dump(mode="json"),headers={"Idempotency-Key":"browser-factor-publication"})
            assert response.status_code==200,response.text
            name="Fixed factor browser "+uuid4().hex[:8]
            strategy_id=(await client.post('/v1/user-strategies',json={'name':name})).json()['strategy']['strategy_id']
            text=_source().replace('EQUITY:SSE:600519','EQUITY:CN.SSE:600519').replace('development-profile',f1_fixture.snapshot['provenance']['data_use']['data_profile_id'])
            text=text.replace('inputs={"ema_fast": 6, "ema_slow": 20}',"inputs="+repr({'factors':{'alpha':{'factor_id':str(request.factor_id),'revision':request.revision}}}))
            text=text.replace('ctx.close > ctx.ema(20)',"ctx.factor('alpha') > -1").replace('ctx.close < ctx.ema(20)',"ctx.factor('alpha') < -1")
            assert (await client.put(f'/v1/user-strategies/{strategy_id}/draft',json={'source_text':text})).status_code==200
            assert (await client.post(f'/v1/user-strategies/{strategy_id}/validate')).json()['validation']['valid']
            assert (await client.post(f'/v1/user-strategies/{strategy_id}/publish')).status_code==200
        async with async_playwright() as playwright:
            browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            try:
                page=await browser.new_page(viewport={'width':1440,'height':1100})
                await page.goto(app.web_url+'/strategies')
                await page.get_by_role('button').filter(has=page.get_by_text(name,exact=True)).click()
                await page.get_by_role('textbox',name='评估快照 ID',exact=True).fill(f1_fixture.snapshot['snapshot_id'])
                await page.get_by_role('button',name='运行研究评估',exact=True).click()
                await expect(page.get_by_text('目标敞口：20.00%',exact=False)).to_be_visible()
                context=page.get_by_label('固定因子上下文',exact=True)
                await expect(context.get_by_text('alpha：',exact=False)).to_be_visible()
                await context.get_by_text('因子引用',exact=True).click()
                await expect(context.get_by_text(str(request.factor_id),exact=True)).to_be_visible()
                run_id=await page.get_by_role('textbox',name='历史评估运行 ID',exact=True).input_value()
                await app.restart_api()
                await page.reload()
                await page.get_by_role('button').filter(has=page.get_by_text(name,exact=True)).click()
                await page.get_by_role('textbox',name='历史评估运行 ID',exact=True).fill(run_id)
                await page.get_by_role('button',name='读取运行记录',exact=True).click()
                await expect(page.get_by_label('固定因子上下文',exact=True)).to_be_visible()
                await expect(page.get_by_text('目标敞口：20.00%',exact=False)).to_be_visible()
                await page.screenshot(path=str(artifacts/'factor-reference.png'),full_page=True)
                await page.goto(app.web_url+f'/factors?factor={request.factor_id}&revision={request.revision}')
                await page.get_by_text('查看策略引用',exact=True).click()
                references=page.get_by_label('策略引用列表',exact=True)
                await expect(references.get_by_role('cell',name=name,exact=False)).to_be_visible()
                await expect(references.get_by_text(f'{strategy_id} / r1',exact=True)).to_be_visible()
                await expect(references.get_by_role('cell',name='alpha',exact=False)).to_be_visible()
            finally:
                await browser.close()
