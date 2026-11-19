"""Original UI plus workflow commands against actual isolated API/PG, no LLM."""
import os
from pathlib import Path
import pytest
from tests.browser_runtime import browser_app
from tests.integration.test_kafka_dispatch import dispatch_environment
from platforms.workflow_hub.adapters.repository import WorkflowRepository


@pytest.mark.browser
async def test_workflow_browser_create_lost_ack_control_and_mobile(dispatch_environment,tmp_path,monkeypatch):
    from playwright.async_api import async_playwright,expect
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1')
    repo=WorkflowRepository(dispatch_environment)
    directory=Path(__file__).resolve().parents[2]/'var/validation/workflow-a-20261119/a11-browser'
    try:
        async with browser_app(dispatch_environment,tmp_path,directory) as app:
            async with async_playwright() as p:
                browser=await p.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
                try:
                    page=await browser.new_page(viewport={'width':1440,'height':1100})
                    errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
                    keys=[]
                    async def lost_ack(route):
                        if route.request.method!='POST':await route.continue_();return
                        keys.append(route.request.headers['idempotency-key'])
                        if len(keys)==1:
                            result=await route.fetch();assert result.status==202
                            await route.abort('connectionfailed')
                        else:await route.continue_()
                    await page.route('**/v1/quant-workflows',lost_ack)
                    await page.goto(app.web_url+'/workflows')
                    await expect(page.get_by_role('heading',name='量化研究工作流')).to_be_visible()
                    await expect(page.get_by_role('link',name='交易终端',exact=True)).to_have_attribute('href','/terminal')
                    await page.get_by_text('新建模拟研究',exact=True).click()
                    await page.get_by_label('模拟研究标的',exact=True).select_option('600036')
                    await page.get_by_role('button',name='创建研究活动').click()
                    await expect(page.get_by_role('status')).to_contain_text('无法连接 API')
                    await page.get_by_role('button',name='创建研究活动').click()
                    await expect(page.get_by_role('heading',name='执行顺序')).to_be_visible()
                    assert len(keys)==2 and keys[0]==keys[1]
                    runs=await repo.list_runs();assert len(runs)==1
                    assert runs[0]['request']['instrument_id']=='EQUITY:CN.SSE:600036'
                    assert await (await repo.pool()).fetchval('select count(*) from workflow.model_calls')==0
                    await expect(page.locator('.wf-flow li')).to_have_count(10)
                    await page.get_by_role('button',name='暂停研究',exact=True).click()
                    await expect(page.locator('.wf-status .wf-badge')).to_have_text('已暂停')
                    await page.get_by_role('button',name='恢复研究',exact=True).click()
                    await expect(page.locator('.wf-status .wf-badge')).to_have_text('排队中')
                    await page.screenshot(path=str(directory/'workflow-desktop.png'),full_page=True)
                    await page.set_viewport_size({'width':390,'height':844})
                    await page.screenshot(path=str(directory/'workflow-mobile.png'),full_page=True)
                    assert await page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
                    await app.restart_api();await page.reload()
                    await expect(page.get_by_role('heading',name='执行顺序')).to_be_visible(timeout=15000)
                    assert len(await repo.list_runs())==1 and not errors
                finally:await browser.close()
    finally:await repo.close()
