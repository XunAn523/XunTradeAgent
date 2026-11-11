"""Real browser + API + PG + bounded worker; no mocked computation or report."""
import asyncio
import os
import json
from pathlib import Path

import pytest

from platforms.trading_hub.adapters.backtest_repository import BacktestRepository
from platforms.trading_hub.domain.backtest_contracts import BacktestRequest
from tests.browser_runtime import browser_app
from tests.integration.test_factor_library import mined
from tests.integration.test_versioned_backtest_worker import worker


@pytest.mark.browser
@pytest.mark.integration
async def test_browser_replay_retry_polling_report_and_restart(fresh_database_url,f1_fixture,mined,tmp_path):
    import httpx
    from playwright.async_api import async_playwright,expect
    library,_,_,_,publication = mined
    await library.publish(publication,"browser-backtest-factor")
    directory = Path(__file__).resolve().parents[2]/"var/validation/s06"
    repo = BacktestRepository(fresh_database_url)
    try:
        async with browser_app(fresh_database_url,f1_fixture.root,directory) as app:
            async with async_playwright() as playwright:
                browser = await playwright.chromium.launch(channel=os.getenv("XUNTRADE_BROWSER_CHANNEL","msedge"),headless=True)
                try:
                    page = await browser.new_page(viewport={"width":1440,"height":1100})
                    keys,created = [],[]
                    async def unknown_ack(route):
                        if route.request.method != "POST":
                            await route.continue_()
                            return
                        keys.append(route.request.headers["idempotency-key"])
                        if len(keys) == 1:
                            response = await route.fetch()
                            assert response.status == 202
                            created.append((await response.json())["run"]["run_id"])
                            await route.abort("connectionfailed")
                        else:
                            await route.continue_()
                    await page.route("**/v1/versioned-backtests",unknown_ack)
                    await page.goto(app.web_url+"/backtests?view=new")
                    await page.get_by_label("按 ID 指定历史修订",exact=True).check()
                    await page.get_by_label("资源 ID",exact=True).fill(str(publication.factor_id))
                    await page.get_by_label("选择数据快照",exact=True).select_option(f1_fixture.snapshot["snapshot_id"])
                    await page.get_by_role("button",name="创建回测任务",exact=True).click()
                    await expect(page.get_by_role("status")).to_contain_text("无法连接 API")
                    await page.get_by_role("button",name="创建回测任务",exact=True).click()
                    await expect(page.get_by_test_id("replay-status")).to_contain_text("QUEUED")
                    assert keys[0] == keys[1]
                    assert (await repo.list())["total"] == 1
                    assert created[0] in page.url
                    active,peak,polls = 0,0,0
                    async def slow_progress(route):
                        nonlocal active,peak,polls
                        active += 1
                        polls += 1
                        peak = max(peak,active)
                        try:
                            await asyncio.sleep(1.2)
                            await route.continue_()
                        finally:
                            active -= 1
                    await page.route("**/v1/versioned-backtests/*?include_report=false",slow_progress)
                    await worker(repo,f1_fixture,tmp_path).run_once()
                    await expect(page.get_by_test_id("replay-status")).to_contain_text("SUCCEEDED",timeout=45000)
                    await expect(page.get_by_test_id("replay-scope")).to_contain_text("原留出段复现")
                    await expect(page.get_by_text("原成本报告复现：逐项一致",exact=False)).to_be_visible()
                    await page.get_by_role("button",name="交易",exact=True).click()
                    await expect(page.get_by_role("heading",name="逐笔成交账本",exact=False)).to_be_visible()
                    await page.get_by_role("button",name="数据与规则",exact=True).click()
                    await expect(page.get_by_text("cash-equity-backtest-v2 / calendar-sampled-metrics-v1",exact=True)).to_be_visible()
                    assert peak <= 1
                    count = polls
                    await asyncio.sleep(2.3)
                    assert polls == count
                    first = await repo.get(created[0])
                    async with page.expect_download() as exported:
                        await page.get_by_role('button',name='下载完整 JSON',exact=True).click()
                    downloaded=await exported.value
                    data=json.loads(Path(await downloaded.path()).read_text(encoding='utf-8'))
                    from platforms.factor_hub.domain.mining_contracts import canonical_hash
                    assert data['run_id']==first['run_id'] and data['report_hash']==first['result_hash']
                    assert canonical_hash(data['report'])==first['result_hash']
                    await app.restart_api()
                    await page.reload()
                    await page.get_by_role("button",name="数据与规则",exact=True).click()
                    await expect(page.get_by_text(first["result_hash"],exact=True)).to_be_visible(timeout=15000)
                    await page.screenshot(path=str(directory/"versioned-report.png"),full_page=True)
                    # A genuinely flat replay must show unavailable Sharpe, never a fabricated zero.
                    async with httpx.AsyncClient(base_url=app.api_url,trust_env=False) as client:
                        payload = BacktestRequest(mode="FACTOR",resource_id=publication.factor_id,revision=publication.revision,
                            snapshot_id=f1_fixture.snapshot["snapshot_id"],scope="EXPLORATORY",execution={"initial_cash":"100"})
                        response = await client.post('/v1/versioned-backtests',json=payload.model_dump(mode="json"),headers={"Idempotency-Key":"browser-zero-variance"})
                        assert response.status_code == 202,response.text
                        second_id = response.json()["run"]["run_id"]
                    await worker(repo,f1_fixture,tmp_path).run_once()
                    second = await repo.get(second_id)
                    assert second["state"] == "SUCCEEDED"
                    assert second["report"]["metrics"]["sharpe"] is None
                    await page.goto(app.web_url+'/backtests?run='+second_id)
                    await expect(page.get_by_test_id("replay-sharpe")).to_have_text('—',timeout=15000)
                    await expect(page.get_by_test_id("replay-scope")).to_contain_text('探索回放')
                    # Delay one old task response while selecting another task in the same component.
                    entered,release = asyncio.Event(),asyncio.Event()
                    async def stale_response(route):
                        response = await route.fetch()
                        entered.set()
                        await release.wait()
                        await route.fulfill(response=response)
                    await page.unroute("**/v1/versioned-backtests/*?include_report=false",slow_progress)
                    await page.route('**/v1/versioned-backtests/'+created[0]+'?include_report=false',stale_response)
                    await page.get_by_role('button',name='回测列表',exact=True).click()
                    await page.get_by_role('button',name='SUCCEEDED · r'+str(publication.revision)+' · '+created[0][-8:],exact=True).click()
                    await asyncio.wait_for(entered.wait(),timeout=10)
                    await page.get_by_role('button',name='回测列表',exact=True).click()
                    await page.get_by_role('button',name='SUCCEEDED · r'+str(publication.revision)+' · '+second_id[-8:],exact=True).click()
                    release.set()
                    await page.get_by_role("button",name="数据与规则",exact=True).click()
                    await expect(page.get_by_text(second["result_hash"],exact=True)).to_be_visible(timeout=15000)
                    await expect(page.get_by_test_id("replay-scope")).to_contain_text('探索回放')
                    assert second_id in page.url
                    await page.set_viewport_size({"width":390,"height":844})
                    await page.screenshot(path=str(directory/"versioned-report-mobile.png"),full_page=True)
                finally:
                    await browser.close()
    finally:
        await repo.close()
