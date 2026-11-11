"""Real PG metadata listing is bounded, tenant scoped and never grants data use."""
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI
from tests.integration.test_paper_strategy_bindings import bindings


@pytest.mark.integration
async def test_snapshot_catalogue_namespace_search_pagination_and_retirement(f1_fixture):
    from apps.api.src.dependencies import get_snapshot_services
    from apps.api.src.routers.snapshots import router
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_snapshot_services] = lambda: SimpleNamespace(snapshots=f1_fixture.snapshots)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
        result = (await client.get('/v1/market/snapshots?query=600519&limit=1')).json()
        assert result['kind'] == 'MARKET_DATASET' and result['total'] == 1
        assert result['items'][0] == f1_fixture.snapshot
        assert not (await client.get('/v1/market/snapshots?offset=1')).json()['items']
        assert not (await client.get('/v1/market/snapshots?query=unknown-agent-id')).json()['items']
        assert (await client.get('/v1/market/snapshots?limit=101')).status_code == 422
        assert (await client.get('/v1/market/snapshots?offset=-1')).status_code == 422
        await f1_fixture.snapshots.retire(f1_fixture.snapshot['snapshot_id'], reason='controlled catalogue retirement')
        assert (await client.get('/v1/market/snapshots')).json()['total'] == 0


@pytest.mark.browser
@pytest.mark.integration
async def test_snapshot_picker_reads_real_catalogue_and_rejects_agent_namespace(fresh_database_url, f1_fixture):
    import os
    from pathlib import Path
    from playwright.async_api import async_playwright, expect
    from tests.browser_runtime import browser_app
    directory = Path(__file__).resolve().parents[2] / 'var/validation/frontend-simplification-20261111/snapshot-picker'
    async with browser_app(fresh_database_url, f1_fixture.root, directory) as app:
        async with httpx.AsyncClient(base_url=app.api_url, trust_env=False) as client:
            response = await client.post('/v1/data/snapshots', json={'provider_id': 'parquet_replay', 'instrument_id': 'EQUITY:CN.SSE:600519', 'timeframe': '1d', 'bar_limit': 14, 'include_forming_context': False, 'refresh': False})
            assert response.status_code == 200, response.text
            agent_id = response.json()['snapshot']['snapshot_id']
        async with async_playwright() as p:
            browser = await p.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL', 'msedge'), headless=True)
            try:
                page = await browser.new_page()
                await page.goto(app.web_url + '/backtests?view=new')
                await page.get_by_label('选择数据快照', exact=True).select_option(f1_fixture.snapshot['snapshot_id'])
                await expect(page.get_by_test_id('selected-market-snapshot')).to_contain_text('300 根')
                await page.get_by_text('检索或按 ID 指定快照', exact=True).click()
                await page.get_by_label('按 ID 指定', exact=True).check()
                await page.get_by_label('数据快照 ID', exact=True).fill(agent_id)
                await expect(page.get_by_test_id('selected-market-snapshot')).to_have_count(0)
                await expect(page.get_by_role('alert')).to_contain_text('snapshot not found')
                await page.screenshot(path=str(directory / 'different-namespace.png'), full_page=True)
                commands = []
                page.on('request', lambda request: commands.append(request.url) if request.method == 'POST' else None)
                await page.goto(app.web_url + '/research?provider_id=parquet_replay&instrument_id=EQUITY:CN.SSE:600519&timeframe=1d')
                await expect(page.get_by_label('搜索并选择股票标的')).to_have_value(__import__('re').compile('600519'))
                await expect(page.get_by_role('button', name='获取/验证', exact=True)).to_be_enabled()
                assert commands == [], 'Passing market context must not freeze inputs or call a model automatically'
            finally:
                await browser.close()


@pytest.mark.browser
@pytest.mark.integration
async def test_historical_strategy_revision_link_does_not_choose_latest(bindings, fresh_database_url, f1_fixture):
    import os
    from pathlib import Path
    from playwright.async_api import async_playwright, expect
    from tests.browser_runtime import browser_app
    await bindings.authoring.save_draft(bindings.strategy_id, bindings.source.replace('target_exposure=0.2', 'target_exposure=0.3'))
    await bindings.authoring.validate(bindings.strategy_id)
    await bindings.authoring.publish(bindings.strategy_id)
    directory = Path(__file__).resolve().parents[2] / 'var/validation/frontend-simplification-20261111/strategy-versions'
    async with browser_app(fresh_database_url, f1_fixture.root, directory) as app:
        async with async_playwright() as p:
            browser = await p.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL', 'msedge'), headless=True)
            try:
                page = await browser.new_page()
                await page.goto(app.web_url + f'/strategies?strategy={bindings.strategy_id}&view=versions')
                await page.get_by_role('link', name='回测 r1', exact=True).click()
                assert 'revision=1' in page.url
                await page.reload()
                await expect(page.get_by_label('从已发布版本选择').locator('option:checked')).to_contain_text('r1')
                await page.get_by_label('选择数据快照', exact=True).select_option(f1_fixture.snapshot['snapshot_id'])
                async with page.expect_response(lambda response: response.request.method == 'POST' and response.url.endswith('/v1/versioned-backtests')) as captured:
                    await page.get_by_role('button', name='创建回测任务', exact=True).click()
                response = await captured.value
                assert response.status == 202, await response.text()
                request = (await response.json())['run']['request']
                assert request['revision'] == 1 and request['resource_id'] == bindings.strategy_id
                await page.screenshot(path=str(directory / 'fixed-revision-one.png'), full_page=True)
            finally:
                await browser.close()
