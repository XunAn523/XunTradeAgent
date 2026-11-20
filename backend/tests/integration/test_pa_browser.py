"""Original pages + actual HTTP API/PG, explicit controlled plans, no model network."""
import json,os
from pathlib import Path
import pytest
from tests.browser_runtime import browser_app
from tests.integration.test_pa_execution import execution_case
from tests.integration.test_kafka_dispatch import dispatch_environment,kafka_delivery
from tests.integration.test_pa_feedback import audit
from tests.integration.test_pa_order_lifecycle import deliver

@pytest.mark.browser
async def test_pa_original_pages_edit_final_hash_lost_ack_and_mobile(execution_case,monkeypatch):
    from playwright.async_api import async_playwright,expect
    f=execution_case;identifier,original,_=await f.create()
    run=await f.pa.get(identifier)
    await f.pool.execute('''insert into pa.data_requests(request_id,tenant_id,idempotency_key,request,request_hash,account_id,state)
        select run_id,tenant_id,idempotency_key,request,request_hash,account_id,'ANALYZING' from pa.runs where run_id=$1::uuid''',identifier)
    monkeypatch.setenv('WORKFLOW_B_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper');monkeypatch.setenv('WORKFLOW_B_MODEL_METADATA',json.dumps(run['request']['model']))
    directory=Path(__file__).resolve().parents[2]/'var/validation/workflow-b-20261120/b05-browser'
    async with browser_app(f.pa.database_url,f.snapshots._artifact_store._root,directory) as app:
        async with async_playwright() as p:
            browser=await p.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            try:
                page=await browser.new_page(viewport={'width':1440,'height':1100});errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
                await page.goto(app.web_url+'/research')
                panel=page.locator('.pa-workflow-panel');await expect(panel).to_be_visible()
                await expect(page.get_by_test_id('pa-state')).to_have_text('待人工确认')
                await page.get_by_label('PA 修改数量',exact=True).fill('100')
                await page.get_by_role('button',name='保存人工修改',exact=True).click()
                await expect(page.get_by_test_id('pa-plan-hash')).not_to_have_text(original.identity())
                # The old hash remains invalid over the actual API.
                response=await page.request.post(app.api_url+'/v1/pa-workflows/'+identifier+'/approve',headers={'Idempotency-Key':'browser-stale-hash'},data={'plan_hash':original.identity()})
                assert response.status==409
                keys=[]
                hold_detail=False
                async def detail_visibility(route):
                    if hold_detail:await route.abort('connectionfailed')
                    else:await route.continue_()
                await page.route('**/v1/pa-workflows/'+identifier,detail_visibility)
                async def lost_ack(route):
                    nonlocal hold_detail
                    keys.append(route.request.headers['idempotency-key'])
                    if len(keys)==1:
                        result=await route.fetch();assert result.status==200,await result.text();hold_detail=True;await route.abort('connectionfailed')
                    else:hold_detail=False;await route.continue_()
                await page.route('**/v1/pa-workflows/*/approve',lost_ack)
                confirm=page.get_by_role('button',name='确认此版本并提交 Paper',exact=True)
                await confirm.click();await expect(page.get_by_role('alert')).to_contain_text('无法连接 API')
                # Controlled read visibility delay retains the original command
                # while its first HTTP acknowledgement is lost.
                await confirm.click()
                await expect(page.get_by_role('status')).to_contain_text('已确认最终计划')
                assert len(keys)==2 and keys[0]==keys[1]
                assert await f.pool.fetchval('select count(*) from pa.approvals')==1
                task=await f.pool.fetchval("select dispatch_id from core.dispatch_tasks where aggregate_id=$1 and payload->>'phase'='EXECUTION'",identifier)
                worker,_=await kafka_delivery(f.pa.database_url,'pa-workflow',str(task),f.execution.execute);await worker.repository.close()
                await audit(f,identifier)
                await page.reload();await expect(page.get_by_test_id('pa-feedback')).to_contain_text('对账通过',timeout=15000)
                assert await f.pool.fetchval('select count(*) from trading.orders')==1
                assert await f.pool.fetchval('select quantity from trading.order_intents')==100
                assert await f.pool.fetchval('select count(*) from pa.model_calls')==0
                order_id=str(await f.pool.fetchval('select order_id from trading.orders'))
                current=page.get_by_test_id('pa-order-'+order_id)
                await expect(current).to_contain_text('待成交')
                await current.get_by_role('button',name='撤销剩余委托',exact=True).click()
                await expect(page.get_by_role('status')).to_contain_text('撤单已派发')
                command_id=str(await f.pool.fetchval('select command_id from pa.order_commands'))
                await deliver(f,{'command_id':command_id})
                await page.reload()
                await expect(page.get_by_test_id('pa-order-'+order_id)).to_contain_text('已撤销',timeout=15000)
                await expect(page.get_by_test_id('pa-lifecycle')).to_contain_text('已撤销')
                await page.get_by_text('原始接纳收据',exact=True).click()
                await expect(page.get_by_text('接纳时 ACCEPTED',exact=False)).to_be_visible()
                await page.screenshot(path=str(directory/'pa-research-desktop.png'),full_page=True)
                await page.set_viewport_size({'width':390,'height':844});await page.screenshot(path=str(directory/'pa-research-mobile.png'),full_page=True)
                assert await page.evaluate('document.documentElement.scrollWidth<=window.innerWidth')
                await page.goto(app.web_url+'/terminal')
                await expect(page.get_by_role('heading',name='交易终端',exact=True)).to_be_visible()
                await page.locator('.pa-workflow-panel>summary').click();await expect(page.get_by_test_id('pa-feedback')).to_be_visible()
                await page.screenshot(path=str(directory/'pa-terminal-mobile.png'),full_page=True)
                await app.restart_api();await page.reload();await page.locator('.pa-workflow-panel>summary').click()
                await expect(page.get_by_test_id('pa-feedback')).to_be_visible(timeout=15000)
                assert not errors,errors
            finally:await browser.close()
