"""Real F1 UI lifecycle, with actual registered search and independent validation."""
import json
import re
import os
import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

from platforms.factor_hub.domain.mining_contracts import MiningRequest
from tests.browser_runtime import browser_app
from tests.integration.test_mining_worker import worker


@pytest.mark.browser
@pytest.mark.integration
async def test_real_workbench_preflight_search_compare_publish_replay_and_empty_states(fresh_database_url,f1_fixture,tmp_path):
    import httpx
    from playwright.async_api import async_playwright,expect
    instance,repository,artifacts=worker(fresh_database_url,f1_fixture,tmp_path)
    directory=Path(__file__).resolve().parents[2]/'var/validation/s05'
    try:
        async with browser_app(fresh_database_url,f1_fixture.root,directory) as app:
            async with async_playwright() as playwright:
                browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
                try:
                    page=await browser.new_page(viewport={'width':1440,'height':1100})
                    browser_errors=[]
                    page.on('pageerror',lambda error:browser_errors.append(str(error)))
                    await page.goto(app.web_url+'/factors')
                    await expect(page.get_by_label('挖掘引擎')).to_have_count(0)
                    await page.get_by_role('button',name='新建实验',exact=True).click()
                    await page.get_by_role('button',name='2. 方法与参数',exact=True).click()
                    await expect(page.get_by_label('挖掘引擎')).to_be_visible()
                    await page.get_by_label('挖掘引擎').select_option('alpha_master_rl_qualified_v1')
                    await expect(page.get_by_label('挖掘配置 JSON',exact=True)).to_have_value(re.compile('alpha_master_rl_qualified_v1'))
                    await page.get_by_label('挖掘引擎').select_option('template_search_v1')
                    await page.get_by_role('button',name='1. 数据',exact=True).click()
                    await page.get_by_label('选择研究快照',exact=True).select_option(f1_fixture.snapshot['snapshot_id'])
                    await page.get_by_label('研究系列',exact=True).fill('browser-f1-study')
                    await page.get_by_role('button',name='2. 方法与参数',exact=True).click()
                    await page.get_by_text('模板、种子、分段、门槛、预算与费用',exact=True).click()
                    config={'seed':7,'templates':[{'kind':'MOMENTUM','parameters':{'window':[2,3]}},
                        {'kind':'EMA_SPREAD','parameters':{'fast':[6],'slow':[3]}}]}
                    await page.get_by_label('挖掘配置 JSON',exact=True).fill(json.dumps(config))
                    await page.get_by_role('button',name='3. 预检与确认',exact=True).click()
                    await page.get_by_role('button',name='运行数据预检',exact=True).click()
                    await expect(page.get_by_label('数据预检结果')).to_contain_text('READY',timeout=25000)
                    await expect(page.get_by_role('button',name='创建挖掘任务',exact=True)).to_be_enabled()
                    await page.get_by_role('button',name='创建挖掘任务',exact=True).click()
                    await expect(page.get_by_test_id('mining-status')).to_contain_text('PENDING')
                    await expect(page.get_by_text('本任务尚无已登记候选；历史因子不会填入本表。',exact=True)).to_be_visible()
                    queued=(await repository.list())['items'][0]
                    slow={'active':0,'maximum':0,'requests':0}
                    entered_slow=asyncio.Event()
                    async def delayed_progress(route):
                        slow['active']+=1
                        slow['requests']+=1
                        slow['maximum']=max(slow['maximum'],slow['active'])
                        entered_slow.set()
                        try:
                            response=await route.fetch()
                            await asyncio.sleep(3)
                            await route.fulfill(response=response)
                        finally:
                            slow['active']-=1
                    progress_url='**/v1/factor-mining/runs/'+queued['run_id']
                    await page.route(progress_url,delayed_progress)
                    await asyncio.wait_for(entered_slow.wait(),timeout=10)
                    await instance.run_once()
                    run=await repository.get(queued['run_id'])
                    assert run['state']=='SUCCEEDED' and run['trial_count']==3 and run['summary']['validated_count']>=1,run
                    await expect(page.get_by_test_id('mining-status')).to_contain_text('SUCCEEDED',timeout=30000)
                    assert slow['maximum']==1 and slow['requests']>=1
                    stopped=slow['requests']
                    await asyncio.sleep(3.1)
                    assert slow['requests']==stopped and slow['active']==0
                    await page.unroute(progress_url,delayed_progress)
                    task=page.get_by_label('挖掘任务详情',exact=True)
                    await task.get_by_text('运行与数据详情',exact=True).click()
                    await expect(task.get_by_test_id('mining-samples')).to_contain_text('已冻结 300 根')
                    resource_text=await task.get_by_test_id('mining-resources').inner_text()
                    displayed_mib=float(resource_text.split('峰值 ')[1].split(' MiB')[0])
                    assert displayed_mib==pytest.approx(run['resources']['maximum_rss_bytes']/1048576,abs=.0051)
                    await expect(task.get_by_role('cell').filter(has_text='INVALID_FORMULA')).to_be_visible()
                    await task.get_by_label('比较候选 1',exact=True).check()
                    await task.get_by_label('比较候选 2',exact=True).check()
                    await task.get_by_role('button',name='比较已选候选',exact=True).click()
                    await expect(task.locator('tbody tr')).to_have_count(2)
                    await task.get_by_role('button',name='清除比较选择',exact=True).click()
                    await expect(task.locator('tbody tr')).to_have_count(3)
                    await task.get_by_role('button',name='候选详情 #1',exact=True).click()
                    await task.get_by_role('button',name='加载搜索段原始值曲线',exact=True).click()
                    await expect(page.get_by_role('img',name='搜索段因子原始值曲线',exact=True)).to_be_visible()
                    await task.get_by_role('button',name='独立报告 r1',exact=True).first.click()
                    factor=page.get_by_label('因子修订详情',exact=True)
                    await expect(factor.get_by_test_id('factor-publication-gate')).to_contain_text('通过')
                    await expect(factor.get_by_text('F1_INDEPENDENT',exact=False)).to_be_visible()
                    await factor.get_by_role('button',name='发布此修订到研究库',exact=True).click()
                    await expect(factor.get_by_text('指定修订已发布到研究库；未启用 Paper 执行。',exact=True)).to_be_visible()
                    await expect(factor.get_by_role('button',name='发布此修订到研究库',exact=True)).to_be_disabled()
                    await factor.get_by_role('button',name='按原执行器重算',exact=True).click()
                    await expect(factor.get_by_role('img',name='已发布因子原始值曲线',exact=True)).to_be_visible()
                    assert (await repository.get(run['run_id']))['trial_count']==3
                    await factor.get_by_role('button',name='选择验证成本权益',exact=True).click()
                    await expect(factor.get_by_text('选择验证区间',exact=False)).to_be_visible()
                    await factor.get_by_role('button',name='最终留出成本权益',exact=True).click()
                    await expect(factor.get_by_text('最终留出区间',exact=False)).to_be_visible()
                    await page.screenshot(path=str(directory/'workbench-published.png'),full_page=True)
                    location=page.url
                    await app.restart_api()
                    await page.goto(location)
                    assert (await repository.get(run['run_id']))['state']=='SUCCEEDED'
                    await expect(page.get_by_label('因子修订详情').get_by_role('button',name='发布此修订到研究库',exact=True)).to_be_disabled()
                    # Real zero-selection result is separate from historical published factors.
                    zero=MiningRequest(snapshot_id=f1_fixture.snapshot['snapshot_id'],research_series_id='browser-zero-selection',
                        templates=({'kind':'MOMENTUM','parameters':{'window':[2,3]}},),validation={'minimum_abs_validation_ic':1})
                    async with httpx.AsyncClient(base_url=app.api_url,trust_env=False) as client:
                        response=await client.post('/v1/factor-mining/runs',json=zero.canonical(),headers={'Idempotency-Key':'browser-zero-selection'})
                        assert response.status_code==201,response.text
                        zero_id=response.json()['run']['run_id']
                    await instance.run_once()
                    zero_run=await repository.get(zero_id)
                    assert zero_run['state']=='SUCCEEDED' and zero_run['summary']['validated_count']==0,zero_run
                    await page.goto(app.web_url+'/factors?run='+zero_id)
                    await expect(page.get_by_text('搜索完成，独立评价通过 0 个。',exact=False)).to_be_visible(timeout=20000)
                    await expect(page.get_by_role('button',name='发布此修订到研究库',exact=True)).to_have_count(0)
                    # Input rejection remains an input failure instead of a fabricated training score.
                    from platforms.data_hub.application.snapshot_service import SnapshotRequest
                    from platforms.data_hub.domain.timeframe import CanonicalTimeframe
                    f1_fixture.snapshots._query_bars.execute.return_value=SimpleNamespace(bars=tuple(f1_fixture.bars[:60]))
                    small=await f1_fixture.snapshots.create(SnapshotRequest('parquet_replay',f1_fixture.bars[0].instrument_id,
                        CanonicalTimeframe.D1,min_bars=40,max_bars=60),idempotency_key='browser-insufficient-snapshot')
                    await page.get_by_role('button',name='新建实验',exact=True).click()
                    await page.get_by_label('选择研究快照',exact=True).select_option(small['snapshot_id'])
                    await page.get_by_role('button',name='3. 预检与确认',exact=True).click()
                    await page.get_by_role('button',name='运行数据预检',exact=True).click()
                    await expect(page.get_by_label('数据预检结果')).to_contain_text('INSUFFICIENT_SAMPLES',timeout=25000)
                    await expect(page.get_by_role('button',name='创建挖掘任务',exact=True)).to_be_disabled()
                    await page.get_by_role('button',name='2. 方法与参数',exact=True).click()
                    await page.get_by_text('模板、种子、分段、门槛、预算与费用',exact=True).click()
                    await page.get_by_label('挖掘配置 JSON',exact=True).fill(json.dumps({'engine_id':'alpha_master_rl_v1'}))
                    await page.get_by_role('button',name='3. 预检与确认',exact=True).click()
                    await page.get_by_role('button',name='运行数据预检',exact=True).click()
                    await expect(page.get_by_role('status')).to_contain_text('template_search_v1',timeout=10000)
                    await page.get_by_role('button',name='2. 方法与参数',exact=True).click()
                    await page.get_by_text('模板、种子、分段、门槛、预算与费用',exact=True).click()
                    await page.get_by_label('挖掘配置 JSON',exact=True).fill('{"templates":{}}')
                    await expect(page.get_by_role('alert')).to_contain_text('配置 JSON 尚未有效')
                    assert (await repository.list())['total']==2
                    async with httpx.AsyncClient(base_url=app.api_url,trust_env=False) as client:
                        response=await client.post('/v1/factor-mining/runs',json={**zero.canonical(),'research_series_id':'browser-cancel'},headers={'Idempotency-Key':'browser-cancel-ui'})
                        cancelled_id=response.json()['run']['run_id']
                    await page.goto(app.web_url+'/factors?run='+cancelled_id)
                    await expect(page.get_by_test_id('mining-status')).to_contain_text('PENDING')
                    await page.get_by_role('button',name='取消挖掘任务',exact=True).click()
                    await expect(page.get_by_test_id('mining-status')).to_contain_text('CANCELLED',timeout=10000)
                    assert (await repository.get(cancelled_id))['state']=='CANCELLED'
                    entered,release=asyncio.Event(),asyncio.Event()
                    async def late_old_task(route):
                        response=await route.fetch()
                        entered.set()
                        await release.wait()
                        await route.fulfill(response=response)
                    await page.route('**/v1/factor-mining/runs/'+run['run_id'],late_old_task)
                    await page.get_by_role('button',name='实验列表',exact=True).click()
                    await page.get_by_role('button',name='SUCCEEDED · browser-f1-study · '+run['run_id'][-8:],exact=True).click()
                    await asyncio.wait_for(entered.wait(),timeout=10)
                    await page.get_by_role('button',name='实验列表',exact=True).click()
                    await page.get_by_role('button',name='SUCCEEDED · browser-zero-selection · '+zero_id[-8:],exact=True).click()
                    release.set()
                    await expect(page.get_by_test_id('mining-status')).to_contain_text('已消费尝试 2')
                    await expect(page.get_by_label('挖掘任务详情').get_by_role('cell').filter(has_text='INVALID_FORMULA')).to_have_count(0)
                    assert zero_id in page.url
                    await page.set_viewport_size({'width':390,'height':844})
                    await page.screenshot(path=str(directory/'workbench-mobile.png'),full_page=True)
                    # A chart gap keeps its original x position and starts a new path segment.
                    await page.evaluate("""async () => {
                      const reactModule=await import('/node_modules/.vite/deps/react.js');
                      const React=reactModule.default ?? reactModule;
                      const clientModule=await import('/node_modules/.vite/deps/react-dom_client.js');
                      const {createRoot}=clientModule.default ?? clientModule;
                      const {default:Chart}=await import('/src/components/charts/AxisSeriesChart.tsx');
                      const element=document.createElement('div'); element.id='gap-fixture'; document.body.appendChild(element);
                      createRoot(element).render(React.createElement(Chart,{series:[{id:'gap',label:'gap',values:[1,2,null,4,5],color:'#fff'}],xAxisLabel:'index',yAxisLabel:'value',ariaLabel:'gap fixture',emptyText:'empty'}));
                    }""")
                    chart=page.get_by_role('img',name='gap fixture',exact=True)
                    await expect(chart).to_have_count(1)
                    path=await chart.locator('path.axis-series-chart__line').get_attribute('d')
                    assert path.count('M')==2 and 'NaN' not in path
                    assert browser_errors==[],browser_errors
                finally:
                    await browser.close()
    finally:
        await repository.close()
        await artifacts.close()
