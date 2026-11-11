from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace
import json
import pytest
import pytest_asyncio
from tests.integration.test_mining_worker import worker,logs
from platforms.factor_hub.domain.mining_contracts import MiningRequest,PublishRevision
from platforms.factor_hub.application.factor_library import FactorLibrary
from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
from platforms.data_hub.application.snapshot_service import SnapshotRequest
from platforms.data_hub.domain.timeframe import CanonicalTimeframe

@pytest_asyncio.fixture
async def combination_components(fresh_database_url,f1_fixture,tmp_path):
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    library=FactorLibrary(repository,artifacts,f1_fixture.snapshots);publications=[];studies=[]
    pool=await repository.pool()
    try:
        # Two predeclared independent historical component studies. Neither is
        # selected using the later combination sample; publication follows both.
        for shift,window in ((700,2),(1400,3)):
            bars=tuple(replace(b,open_time=b.open_time-timedelta(days=shift),close_time=b.close_time-timedelta(days=shift)) for b in f1_fixture.bars)
            await pool.executemany("""insert into market.market_calendar_sessions(calendar_id,calendar_version,trading_date,session_no,open_at,close_at,is_trading_day)
                values('CONTROLLED_F1','v1',$1,1,$2,$3,true) on conflict do nothing""",[(b.open_time.date(),b.open_time,b.close_time) for b in bars])
            f1_fixture.snapshots._query_bars.execute.return_value=SimpleNamespace(bars=bars)
            snapshot=await f1_fixture.snapshots.create(SnapshotRequest('parquet_replay',bars[0].instrument_id,CanonicalTimeframe.D1,min_bars=300,max_bars=300),idempotency_key='component-'+str(shift))
            request=MiningRequest(snapshot_id=snapshot['snapshot_id'],research_series_id='component-'+str(shift),templates=({'kind':'MOMENTUM','parameters':{'window':[window]}},))
            run=await repository.create(request,'component-'+str(shift));assert await instance.run_once()
            result=await repository.get(run['run_id']);assert result['state']=='SUCCEEDED',(result,logs(tmp_path))
            assert result['summary']['validated_count']>=1,result['summary']
            ref=next(r for r in result['summary']['registered'] if r['passed']);publications.append(PublishRevision(**{k:ref[k] for k in ('factor_id','revision','validation_report_id')}));studies.append(snapshot)
        for i,p in enumerate(publications):await library.publish(p,'component-publication-'+str(i))
        f1_fixture.snapshots._query_bars.execute.return_value=SimpleNamespace(bars=tuple(f1_fixture.bars))
        yield instance,repository,artifacts,library,publications,studies
    finally:await artifacts.close();await repository.close()

def request(snapshot,publications,series):
    return MiningRequest(snapshot_id=snapshot['snapshot_id'],research_series_id=series,engine_id='factor_combination_v1',
        combination={'factors':[{'factor_id':p.factor_id,'revision':p.revision} for p in publications],
                     'weight_grid':[[.5,.5],[.75,.25],[.25,.75]]},budget={'max_attempts':3,'max_seconds':60})

@pytest.mark.integration
async def test_real_fixed_factor_combination_fit_freeze_holdout_publish_reuse_and_revocation(combination_components,f1_fixture,tmp_path):
    instance,repository,artifacts,library,publications,studies=combination_components
    config=request(f1_fixture.snapshot,publications,'combination-formal-acceptance')
    from platforms.factor_hub.application.preflight_service import FactorPreflightService
    preview=await FactorPreflightService(repository,environment=instance.preparation_environment,directory=tmp_path/'preflight').inspect(config)
    assert preview['can_create'],preview
    run=await repository.create(config,'combination-formal-acceptance');assert await instance.run_once()
    result=await repository.get(run['run_id']);assert result['state']=='SUCCEEDED',(result,logs(tmp_path))
    assert result['trial_count']==3
    searched=await library._search_for_run(result)
    assert all(t['definition']['components'][0]['factor_id']==str(publications[0].factor_id) for t in searched['attempts'])
    assert result['summary']['validated_count']>=1,(result['summary'],[(t['status'],t.get('selection',{}).get('reasons')) for t in searched['attempts']])
    ref=next(r for r in result['summary']['registered'] if r['passed']);published=PublishRevision(**{k:ref[k] for k in ('factor_id','revision','validation_report_id')})
    await library.publish(published,'combination-explicit-publication')
    first=await library.evaluate(str(published.factor_id),published.revision,snapshot_id=f1_fixture.snapshot['snapshot_id'])
    await repository.close()
    assert await library.evaluate(str(published.factor_id),published.revision,snapshot_id=f1_fixture.snapshot['snapshot_id'])==first
    repeated=await repository.create(config.model_copy(update={'research_series_id':'combination-same-holdout'}),'combination-repeat');assert await instance.run_once()
    again=await repository.get(repeated['run_id']);assert again['state']=='SUCCEEDED' and again['summary']['validated_count']==0
    assert again['summary']['independent_validation_state']=='REJECTED'
    await library.revoke(str(publications[0].factor_id),publications[0].revision,reason='controlled component revocation',key='revoke-combination-component')
    with pytest.raises(MiningConflict):await library.evaluate(str(published.factor_id),published.revision,snapshot_id=f1_fixture.snapshot['snapshot_id'])
    assert (await repository.get(run['run_id']))['state']=='SUCCEEDED'

@pytest.mark.integration
async def test_unpublished_revision_and_component_training_overlap_fail_before_search(combination_components,f1_fixture,tmp_path):
    instance,repository,artifacts,library,publications,studies=combination_components
    config=request(f1_fixture.snapshot,publications,'combination-wrong-revision')
    refs=list(config.combination.factors);refs[0]=refs[0].model_copy(update={'revision':refs[0].revision+1})
    bad=config.model_copy(update={'combination':config.combination.model_copy(update={'factors':tuple(refs)})})
    from platforms.factor_hub.application.preflight_service import FactorPreflightService
    preflight=FactorPreflightService(repository,environment=instance.preparation_environment,directory=tmp_path/'preflight')
    assert not (await preflight.inspect(bad))['can_create']
    with pytest.raises(MiningConflict,match='exact'):await repository.create(bad,'combination-wrong-revision')
    overlap=request(studies[0],publications,'combination-overlap')
    assert not (await preflight.inspect(overlap))['can_create']
    run=await repository.create(overlap,'combination-overlap');assert await instance.run_once()
    result=await repository.get(run['run_id']);assert result['state']=='FAILED' and result['trial_count']==0,(result,logs(tmp_path))
    assert result['error']['reason']=='COMPONENT_STUDY_MUST_PRECEDE_COMBINATION_INPUT'

@pytest.mark.browser
@pytest.mark.integration
async def test_actual_combination_workbench_preflight_and_durable_run(combination_components,f1_fixture,tmp_path):
    import os
    from pathlib import Path
    from playwright.async_api import async_playwright,expect
    from tests.browser_runtime import browser_app
    instance,repository,artifacts,library,publications,studies=combination_components
    config=request(f1_fixture.snapshot,publications,'combination-browser')
    directory=Path(__file__).resolve().parents[2]/'var/validation/five-steps/f3-browser'
    async with browser_app(repository._database_url,f1_fixture.root,directory) as app:
        async with async_playwright() as p:
            browser=await p.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            try:
                page=await browser.new_page(viewport={'width':1440,'height':1000});errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
                await page.goto(app.web_url+'/factors?view=new')
                await page.get_by_label('选择研究快照',exact=True).select_option(f1_fixture.snapshot['snapshot_id'])
                await page.get_by_label('研究系列',exact=True).fill('combination-browser')
                await page.get_by_role('button',name='2. 方法与参数',exact=True).click()
                await page.get_by_label('挖掘引擎').select_option('factor_combination_v1')
                for index, publication in enumerate(publications,1):
                    value=json.dumps([str(publication.factor_id),publication.revision],separators=(',',':'))
                    await page.get_by_label('组合组件 '+str(index),exact=True).select_option(value)
                await page.get_by_label('最大尝试数',exact=True).fill('3')
                await page.get_by_label('最长运行秒数',exact=True).fill('60')
                await page.get_by_role('button',name='3. 预检与确认',exact=True).click()
                await page.get_by_role('button',name='运行数据预检',exact=True).click()
                await expect(page.get_by_label('数据预检结果')).to_contain_text('READY',timeout=25000)
                await page.get_by_role('button',name='2. 方法与参数',exact=True).click()
                await page.get_by_label('最大尝试数',exact=True).fill('4')
                await page.get_by_role('button',name='3. 预检与确认',exact=True).click()
                await expect(page.get_by_role('button',name='创建挖掘任务',exact=True)).to_be_disabled()
                await page.get_by_role('button',name='运行数据预检',exact=True).click()
                await expect(page.get_by_role('button',name='创建挖掘任务',exact=True)).to_be_enabled(timeout=25000)
                await page.get_by_role('button',name='创建挖掘任务',exact=True).click()
                await expect(page.get_by_test_id('mining-status')).to_contain_text('PENDING')
                assert await instance.run_once()
                await expect(page.get_by_test_id('mining-status')).to_contain_text('SUCCEEDED',timeout=20000)
                await page.screenshot(path=str(directory/'combination-desktop.png'),full_page=True)
                await page.set_viewport_size({'width':390,'height':844});await page.screenshot(path=str(directory/'combination-mobile.png'),full_page=True)
                assert errors==[]
            finally:await browser.close()
