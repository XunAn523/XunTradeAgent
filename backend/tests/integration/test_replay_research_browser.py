import json
import os
from pathlib import Path
import re
import asyncpg
import httpx
import pytest
from tests.browser_runtime import browser_app

@pytest.mark.browser
@pytest.mark.integration
async def test_actual_replay_selection_snapshot_analysis_restart_and_source_switch(fresh_database_url,tmp_path,monkeypatch):
    from playwright.async_api import async_playwright,expect
    monkeypatch.setenv('AGENT_RUN_BACKEND','postgres')
    directory=Path(__file__).resolve().parents[2]/'var/validation/five-steps/replay-browser'
    async with browser_app(fresh_database_url,tmp_path/'objects',directory) as app:
        async with async_playwright() as p:
            browser=await p.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            try:
                page=await browser.new_page(viewport={'width':1440,'height':1000});errors=[];requests=[]
                page.on('pageerror',lambda e:errors.append(str(e)));page.on('request',lambda r:requests.append(r.url))
                await page.goto(app.web_url+'/research')
                await expect(page.get_by_label('可审计依据')).to_have_count(0)
                await page.locator('.analysis-settings > summary').click()
                await page.get_by_label('研究数据来源').select_option('parquet_replay')
                await expect(page.get_by_test_id('research-replay-banner')).to_contain_text('模拟数据')
                field=page.get_by_label('搜索并选择股票标的');await expect(field).to_be_enabled()
                await field.fill('600000');await expect(page.get_by_role('option',name=re.compile('600000'))).to_have_count(0)
                await field.fill('600519');await page.get_by_role('option',name=re.compile('600519')).click()
                await page.get_by_label('获取K线数量').fill('14')
                async with page.expect_response(lambda r:'/v1/data/snapshots' in r.url and r.request.method=='POST') as captured:
                    await page.get_by_role('button',name='获取/验证',exact=True).click()
                response=await captured.value;assert response.status==200
                snapshot=(await response.json())['snapshot'];assert snapshot['closed_bar_count']==14 and snapshot['fixture_version']=='builtin-cn-equity-v1'
                await page.get_by_label('Agent 分析模型').select_option('deterministic')
                await page.get_by_placeholder('输入本次研究目标；将随创建回合请求提交到后端').fill('内置模拟数据功能验收，保持 NO_TRADE，不创建委托。')
                async with page.expect_response(lambda r:'/workspaces/' in r.url and '/runs' in r.url and r.request.method=='POST') as captured:
                    await page.get_by_role('button',name='开始分析',exact=True).click()
                response=await captured.value;assert response.status==200
                run=(await response.json())['run']
                await expect(page.get_by_text('COMPLETED · 阶段二',exact=True)).to_be_visible(timeout=30000)
                await page.get_by_role('button',name='过程',exact=True).click();await page.get_by_text('技术详情',exact=True).click();await page.get_by_text('模型输出',exact=True).click();await expect(page.get_by_text('VALIDATED',exact=True)).to_be_visible()
                await page.screenshot(path=str(directory/'replay-desktop.png'),full_page=True)
                await page.set_viewport_size({'width':390,'height':844});await expect(page.get_by_test_id('research-replay-banner')).to_be_visible()
                await page.screenshot(path=str(directory/'replay-mobile.png'),full_page=True)
                assert not any('/v1/market/' in url and 'parquet_replay' in url for url in requests)
                await app.restart_api()
                async with httpx.AsyncClient(trust_env=False,timeout=10) as c:
                    restored=await c.get(app.api_url+'/v1/runs/'+run['run_id']);restored.raise_for_status()
                    value=restored.json()['run'];assert value['state']=='completed' and value['snapshot']['snapshot_hash']==snapshot['snapshot_hash']
                    bars=await c.get(app.api_url+'/v1/data/snapshots/'+snapshot['snapshot_id']+'/bars');bars.raise_for_status();assert len(bars.json()['bars'])==14
                await page.reload()
                await expect(page.get_by_test_id('agent-run-state')).to_contain_text('COMPLETED')
                await page.get_by_role('button',name='依据',exact=True).click()
                await expect(page.get_by_label('可审计依据').locator('li')).to_have_count(len(value['decision']['decision_trace']))
                await page.locator('.analysis-settings > summary').click()
                await page.get_by_label('研究数据来源').select_option('eastmoney_public')
                await expect(field).to_have_value('');await expect(page.get_by_role('button',name='开始分析',exact=True)).to_be_disabled()
                await page.goto(app.web_url+'/workspace')
                resume=page.get_by_role('link',name=re.compile('继续Agent 研究'))
                await expect(resume).to_have_attribute('href','/research?run='+run['run_id'])
                await resume.click()
                await expect(page.get_by_test_id('agent-run-state')).to_contain_text('COMPLETED')
                assert errors==[]
                connection=await asyncpg.connect(fresh_database_url)
                try:
                    for table in ('trading.orders','trading.order_intents','trading.fills'):assert await connection.fetchval('select count(*) from '+table)==0
                finally:await connection.close()
            finally:await browser.close()
