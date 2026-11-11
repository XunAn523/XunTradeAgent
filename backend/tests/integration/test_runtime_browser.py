"""Recovery UI over a real API/database; the lost response was committed first."""
import asyncio
import os
from pathlib import Path

import pytest

from platforms.shared.adapters.postgres.consumer_replay_repository import PostgresConsumerReplayRepository
from tests.browser_runtime import browser_app
from tests.integration.test_consumer_replay import quarantined,worker_for
from tests.contract.test_flink_observation import flink_rest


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
                    await page.get_by_text('行情隔离记录',exact=True).click()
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


@pytest.mark.browser
@pytest.mark.integration
async def test_runtime_browser_shows_only_current_confirmed_flink_checkpoint(fresh_database_url,tmp_path,monkeypatch,flink_rest):
    from playwright.async_api import async_playwright,expect
    for key,value in {'MARKET_INGESTION_BACKEND':'postgres','FLINK_REST_URL':flink_rest.url,
            'CLICKHOUSE_URL':'http://127.0.0.1:1','KAFKA_BOOTSTRAP_SERVERS':'127.0.0.1:1'}.items():
        monkeypatch.setenv(key,value)
    directory=Path(__file__).resolve().parents[2]/'var/validation/s07-flink-health'
    async with browser_app(fresh_database_url,tmp_path,directory) as app:
        async with async_playwright() as playwright:
            browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            try:
                page=await browser.new_page(viewport={'width':1440,'height':1100})
                await page.goto(app.web_url+'/runtime')
                await page.get_by_text('服务与依赖详情',exact=True).click()
                checkpoint=page.get_by_test_id('runtime-flink-checkpoint')
                await expect(checkpoint).to_contain_text('已完成 2 次检查点',timeout=15000)
                await expect(page.get_by_test_id('runtime-status')).to_contain_text('尚未就绪')
                assert 'PRIVATE_CHECKPOINT_PATH' not in await page.locator('body').inner_text()
                await page.screenshot(path=str(directory/'checkpoint-desktop.png'),full_page=True)
                await page.set_viewport_size({'width':390,'height':844})
                await page.screenshot(path=str(directory/'checkpoint-mobile.png'),full_page=True)
                flink_rest.jobs[0]['state']='FAILED'
                await page.get_by_role('button',name='刷新状态',exact=True).click()
                await expect(checkpoint).to_have_count(0,timeout=15000)
                await expect(page.get_by_label('系统异常').get_by_text('FlinkJobUnavailable',exact=False)).to_be_visible()
                await expect(page.get_by_test_id('runtime-status')).to_contain_text('尚未就绪')
            finally:await browser.close()
