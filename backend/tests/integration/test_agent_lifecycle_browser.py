"""Agent page acceptance against real snapshots, two stages, PG and HTTP."""
import asyncio
import os
from pathlib import Path

import asyncpg
import httpx
import pytest

from tests.browser_runtime import browser_app


@pytest.fixture
def local_agent(monkeypatch, tmp_path):
    for key, value in {'AGENT_RUN_BACKEND': 'postgres', 'AGENT_ANALYSIS_ENGINE': 'deterministic',
            'CATALOG_BACKEND': 'seeded', 'WATCHLIST_BACKEND': 'memory', 'MARKET_INGESTION_BACKEND': 'disabled',
            'AGENT_AUDIT_DIR': str(tmp_path / 'agent-audit')}.items():
        monkeypatch.setenv(key, value)


async def prepare(page, app):
    await page.goto(app.web_url + '/research')
    await page.locator('.analysis-settings > summary').click()
    await page.get_by_label('研究数据来源').select_option('parquet_replay')
    await page.get_by_label('获取K线数量').fill('80')
    await page.get_by_label('搜索并选择股票标的').fill('600519')
    await page.get_by_role('option').filter(has_text='600519').first.click()
    await page.get_by_role('button', name='获取/验证', exact=True).click()
    await page.get_by_role('button', name='已验证', exact=True).wait_for()
    await page.get_by_role('button', name='开始分析', exact=True).click()


@pytest.mark.browser
@pytest.mark.integration
async def test_agent_terminal_does_not_wait_for_endless_stream(local_agent, fresh_database_url, tmp_path):
    from playwright.async_api import async_playwright, expect
    directory = Path(__file__).resolve().parents[2] / 'var/validation/s08-agent-terminal'
    async with browser_app(fresh_database_url, tmp_path, directory, app_target='tests.agent_lifecycle_app:app') as app:
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL', 'msedge'), headless=True)
            try:
                page = await browser.new_page()
                await prepare(page, app)
                await expect(page.get_by_role('button', name='开始分析', exact=True)).to_be_enabled(timeout=6000)
                await expect(page.get_by_text('COMPLETED · 阶段二', exact=True)).to_be_visible()
                await page.get_by_role('button',name='过程',exact=True).click()
                await page.get_by_text('技术详情',exact=True).click()
                await page.get_by_role('button', name='模型输出', exact=True).click()
                await expect(page.get_by_text('VALIDATED', exact=True)).to_be_visible()
                async with httpx.AsyncClient() as client:
                    async with asyncio.timeout(3):
                        while not (await client.get(app.api_url + '/acceptance/streams')).json()['closed']:
                            await asyncio.sleep(.05)
                    stats = (await client.get(app.api_url + '/acceptance/streams')).json()
                assert len(stats['requests']) == stats['closed'] == 1
                connection = await asyncpg.connect(fresh_database_url)
                try:
                    assert await connection.fetchval('select count(*) from analysis_runs') == 1
                    assert await connection.fetchval('select count(*) from trading.orders') == 0
                finally:
                    await connection.close()
                await page.screenshot(path=str(directory / 'completed.png'), full_page=True)
            finally:
                await browser.close()


@pytest.mark.browser
@pytest.mark.integration
async def test_agent_reconnect_cursor_duplicate_and_reference_retry(local_agent, fresh_database_url, tmp_path):
    from playwright.async_api import async_playwright, expect
    directory = Path(__file__).resolve().parents[2] / 'var/validation/s08-agent-resume'
    async with browser_app(fresh_database_url, tmp_path, directory, app_target='tests.agent_lifecycle_app:app') as app:
        async with httpx.AsyncClient() as client:
            await client.post(app.api_url + '/acceptance/mode/resume')
            async with async_playwright() as playwright:
                browser = await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL', 'msedge'), headless=True)
                try:
                    page = await browser.new_page()
                    await prepare(page, app)
                    await expect(page.get_by_role('button', name='开始分析', exact=True)).to_be_enabled(timeout=6000)
                    stats = (await client.get(app.api_url + '/acceptance/streams')).json()
                    assert len(stats['requests']) == 2 and stats['requests'][1]['after']
                    await page.get_by_role('button',name='过程',exact=True).click()
                    identifiers = await page.locator('[data-event-id]').evaluate_all('(items)=>items.map(item=>item.dataset.eventId)')
                    assert identifiers and len(identifiers) == len(set(identifiers))
                    await client.post(app.api_url + '/acceptance/mode/wrong-reference')
                    await page.locator('textarea').fill('CONTROLLED_REFERENCE_RETRY')
                    await page.get_by_role('button', name='开始分析', exact=True).click()
                    await expect(page.get_by_role('button', name='重试读取进度', exact=True)).to_be_visible(timeout=3000)
                    await expect(page.get_by_role('button', name='开始分析', exact=True)).to_be_disabled()
                    await expect(page.get_by_text('Agent 进度引用与当前运行或输入快照不匹配。', exact=True)).to_be_visible()
                    await client.post(app.api_url + '/acceptance/mode/endless')
                    await page.get_by_role('button', name='重试读取进度', exact=True).click()
                    await expect(page.get_by_role('button', name='开始分析', exact=True)).to_be_enabled(timeout=6000)
                    connection = await asyncpg.connect(fresh_database_url)
                    try:
                        assert await connection.fetchval('select count(*) from analysis_runs') == 2
                        assert await connection.fetchval('select count(*) from trading.orders') == 0
                    finally:
                        await connection.close()
                finally:
                    await browser.close()


@pytest.mark.browser
@pytest.mark.integration
async def test_agent_hidden_and_unmounted_followers_close_requests(local_agent, fresh_database_url, tmp_path):
    from playwright.async_api import async_playwright
    directory = Path(__file__).resolve().parents[2] / 'var/validation/s08-agent-visibility'
    async with browser_app(fresh_database_url, tmp_path, directory, app_target='tests.agent_lifecycle_app:app') as app:
        async with httpx.AsyncClient() as client:
            await client.post(app.api_url + '/acceptance/mode/slow')
            async with async_playwright() as playwright:
                browser = await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL', 'msedge'), headless=True)
                try:
                    page = await browser.new_page()
                    await prepare(page, app)
                    async with asyncio.timeout(3):
                        while not (await client.get(app.api_url + '/acceptance/streams')).json()['requests']:
                            await asyncio.sleep(.05)
                    await page.evaluate("Object.defineProperty(document,'hidden',{configurable:true,get:()=>true});document.dispatchEvent(new Event('visibilitychange'))")
                    await asyncio.sleep(.4)
                    hidden = (await client.get(app.api_url + '/acceptance/streams')).json()
                    assert hidden['closed'] == 1
                    await asyncio.sleep(1.4)
                    assert (await client.get(app.api_url + '/acceptance/streams')).json() == hidden
                    await page.evaluate("Object.defineProperty(document,'hidden',{configurable:true,get:()=>false});document.dispatchEvent(new Event('visibilitychange'));for(let i=0;i<10;i++)window.dispatchEvent(new Event('focus'))")
                    async with asyncio.timeout(3):
                        while len((await client.get(app.api_url + '/acceptance/streams')).json()['requests']) < 2:
                            await asyncio.sleep(.05)
                    await page.get_by_role('link', name='工作台', exact=True).first.click()
                    await page.wait_for_url('**/workspace')
                    await asyncio.sleep(.4)
                    unmounted = (await client.get(app.api_url + '/acceptance/streams')).json()
                    assert len(unmounted['requests']) == unmounted['closed'] == 2
                    await asyncio.sleep(1.4)
                    assert (await client.get(app.api_url + '/acceptance/streams')).json() == unmounted
                finally:
                    await browser.close()
