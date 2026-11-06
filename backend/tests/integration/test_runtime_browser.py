"""Recovery UI over a real API/database; the lost response was committed first."""
import asyncio
import os
from pathlib import Path

import pytest

from platforms.shared.adapters.postgres.consumer_replay_repository import PostgresConsumerReplayRepository
from tests.browser_runtime import browser_app
from tests.integration.test_consumer_replay import quarantined,worker_for


@pytest.mark.browser
@pytest.mark.integration
async def test_runtime_browser_recovery_retry_and_restart(consumption,fresh_database_url,tmp_path,monkeypatch):
    from playwright.async_api import async_playwright,expect
    original=await quarantined(consumption)
    monkeypatch.setenv('PAPER_MATCHING_GROUP_ID',consumption.repository.consumer_name)
    directory=Path(__file__).resolve().parents[2]/'var/validation/s07-runtime'
    repository=PostgresConsumerReplayRepository(fresh_database_url,consumer_name=consumption.repository.consumer_name)
    try:
        async with browser_app(fresh_database_url,tmp_path,directory) as app:
            async with async_playwright() as playwright:
                browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
                try:
                    page=await browser.new_page(viewport={'width':1440,'height':1100})
                    keys=[]
                    async def lost_ack(route):
                        keys.append(route.request.headers['idempotency-key'])
                        if len(keys)==1:
                            response=await route.fetch()
                            assert response.status==202
                            await route.abort('connectionfailed')
                        else:
                            await route.continue_()
                    await page.route('**/v1/runtime/consumer-deliveries/*/replays',lost_ack)
                    await page.goto(app.web_url+'/runtime')
                    await expect(page.get_by_test_id('runtime-status')).to_contain_text('尚未就绪')
                    await page.get_by_role('button',name='查看记录',exact=True).click()
                    await expect(page.get_by_text(original['delivery_id'],exact=False)).to_be_visible()
                    await page.get_by_label('修复说明',exact=True).fill('controlled browser recovery')
                    await page.get_by_role('button',name='提交恢复请求',exact=True).click()
                    await expect(page.get_by_role('status')).to_contain_text('无法连接 API')
                    await page.get_by_role('button',name='提交恢复请求',exact=True).click()
                    await expect(page.get_by_test_id('consumer-replay-status')).to_contain_text('QUEUED')
                    assert len(keys)==2 and keys[0]==keys[1]
                    assert await consumption.connection.fetchval('select count(*) from core.consumer_replay_requests')==1
                    assert await consumption.connection.fetchval('select count(*) from core.test_consumer_effects')==0
                    await worker_for(repository,consumption).run_once()
                    await expect(page.get_by_test_id('consumer-replay-status')).to_contain_text('SUCCEEDED',timeout=10000)
                    assert await consumption.connection.fetchval('select count(*) from core.test_consumer_effects')==1
                    await app.restart_api()
                    await page.reload()
                    await expect(page.get_by_test_id('consumer-replay-status')).to_contain_text('SUCCEEDED',timeout=15000)
                    await page.screenshot(path=str(directory/'runtime-desktop.png'),full_page=True)
                    await page.set_viewport_size({'width':390,'height':844})
                    await page.screenshot(path=str(directory/'runtime-mobile.png'),full_page=True)
                finally:
                    await browser.close()
    finally:
        await repository.close()
