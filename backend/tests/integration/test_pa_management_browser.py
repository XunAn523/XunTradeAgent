"""Budget requests and policy revoke in original UI, real HTTP/PG, no model calls."""
import json,os
from pathlib import Path
import pytest
from tests.browser_runtime import browser_app
from tests.integration.test_pa_execution import execution_case
from tests.integration.test_kafka_dispatch import dispatch_environment
from tests.integration.test_pa_management import setup,proof,MODEL,AUTH

@pytest.mark.browser
async def test_pa_management_browser_proposal_operator_review_and_revoke(execution_case,monkeypatch):
    from playwright.async_api import async_playwright,expect
    f=execution_case;manager,grant_id,_=await setup(f);identifier,_,_=await f.create()
    await f.pool.execute('''insert into pa.data_requests(request_id,tenant_id,idempotency_key,request,request_hash,account_id,state)
        select run_id,tenant_id,idempotency_key,request,request_hash,account_id,'ANALYZING' from pa.runs where run_id=$1::uuid''',identifier)
    monkeypatch.setenv('WORKFLOW_B_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper');monkeypatch.setenv('WORKFLOW_B_MODEL_METADATA',json.dumps(MODEL))
    directory=Path(__file__).resolve().parents[2]/'var/validation/pa-hardening-20261120/management-browser'
    async with browser_app(f.pa.database_url,f.snapshots._artifact_store._root,directory) as app:
        async with async_playwright() as p:
            browser=await p.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            try:
                page=await browser.new_page(viewport={'width':1440,'height':1100});errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
                await page.goto(app.web_url+'/research')
                panel=page.get_by_test_id('pa-management');await panel.locator('>summary').click()
                await expect(page.get_by_test_id('pa-budget')).to_contain_text('活动 1/3')
                await panel.get_by_role('button',name='提交次数变更申请',exact=True).click()
                await expect(page.get_by_test_id('pa-management-notice')).to_contain_text('原额度暂未改变')
                request=str(await f.pool.fetchval("select request_id from pa.management_requests where kind='EXTEND_PA_ACTIVITIES'"))
                await expect(page.get_by_test_id('pa-budget')).to_contain_text('活动 1/3')
                assert await f.pool.fetchval('select pa.activity_limit($1::uuid)',grant_id)==3
                assert await panel.get_by_role('button',name='批准',exact=True).count()==0
                # Explicit trusted operator fixture, never an HTTP approval route.
                await manager.review(request,'APPROVED',AUTH,'浏览器验收由本机操作者批准')
                await page.reload();panel=page.get_by_test_id('pa-management');await panel.locator('>summary').click()
                await expect(page.get_by_test_id('pa-budget')).to_contain_text('活动 1/4')
                await panel.get_by_text('申请自动执行政策',exact=True).click()
                await panel.get_by_role('button',name='提交自动政策申请',exact=True).click()
                await expect(page.get_by_test_id('pa-management-notice')).to_contain_text('尚未启用')
                assert await f.pool.fetchval('select count(*) from pa.auto_policies')==0
                proposal=await f.pool.fetchrow("select request_id,payload from pa.management_requests where kind='AUTO_POLICY'")
                from datetime import datetime
                body=json.loads(proposal['payload']);until=datetime.fromisoformat(body['policy']['valid_until'])
                approved=await manager.review(str(proposal['request_id']),'APPROVED',AUTH,'本机核验受控技术证据',qualification=proof(f,until),current_model=MODEL)
                await page.reload();panel=page.get_by_test_id('pa-management');await panel.locator('>summary').click()
                await panel.get_by_text('已有自动政策与撤销',exact=True).click()
                policy=page.get_by_test_id('pa-policy-'+approved['policy_id']);await expect(policy).to_contain_text('有效')
                await policy.get_by_role('button',name='撤销此自动政策',exact=True).click()
                await expect(policy).to_contain_text('已撤销')
                await panel.get_by_text('申请与审核记录',exact=True).click()
                await expect(page.get_by_test_id('pa-management-request-'+request)).to_contain_text('已批准')
                await page.screenshot(path=str(directory/'management-desktop.png'),full_page=True)
                await page.set_viewport_size({'width':390,'height':844});await page.screenshot(path=str(directory/'management-mobile.png'),full_page=True)
                assert await page.evaluate('document.documentElement.scrollWidth<=window.innerWidth')
                assert not errors,errors
                assert await f.pool.fetchval('select count(*) from pa.model_calls')==0
                assert await f.pool.fetchval('select committed_cny+reserved_cny from workflow.model_grants')==0
            finally:await browser.close()
