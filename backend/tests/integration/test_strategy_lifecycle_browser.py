"""Real persisted strategy edits with explicitly delayed browser responses."""
import asyncio
import os
from pathlib import Path

import httpx
import pytest

from tests.browser_runtime import browser_app


async def seed(app):
    result = []
    async with httpx.AsyncClient() as client:
        for label in ('CONTROLLED_STRATEGY_A', 'CONTROLLED_STRATEGY_B'):
            created = await client.post(app.api_url + '/v1/user-strategies', json={'name': label})
            assert created.status_code == 201, created.text
            strategy = created.json()['strategy']
            saved = await client.put(app.api_url + '/v1/user-strategies/' + strategy['strategy_id'] + '/draft',
                json={'source_text': '# ' + label})
            assert saved.status_code == 200, saved.text
            result.append(saved.json()['strategy'])
    return result


@pytest.mark.browser
@pytest.mark.integration
async def test_strategy_selection_and_saved_response_preserve_current_edits(fresh_database_url, tmp_path):
    from playwright.async_api import async_playwright, expect
    directory = Path(__file__).resolve().parents[2] / 'var/validation/s08-strategy-edits'
    async with browser_app(fresh_database_url, tmp_path, directory) as app:
        first, second = await seed(app)
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL', 'msedge'), headless=True)
            releases = []
            try:
                page = await browser.new_page()
                page.on('dialog', lambda dialog: dialog.accept())
                failures = []
                page.on('requestfailed', lambda request: failures.append(request.url))
                started = asyncio.Event(); release = asyncio.Event(); finished = asyncio.Event(); releases.append(release)
                async def old_selection(route):
                    response = await route.fetch()
                    started.set()
                    await release.wait()
                    try: await route.fulfill(response=response)
                    finally: finished.set()
                await page.route('**/v1/user-strategies/' + first['strategy_id'], old_selection)
                await page.goto(app.web_url + '/strategies')
                await page.get_by_role('button').filter(has=page.get_by_text(first['name'], exact=True)).click()
                await asyncio.wait_for(started.wait(), 3)
                await page.get_by_role('button').filter(has=page.get_by_text(second['name'], exact=True)).click()
                editor = page.get_by_label('Python 策略代码')
                await expect(editor).to_have_value(second['draft']['source_text'])
                release.set(); await asyncio.wait_for(finished.wait(), 3)
                await expect(editor).to_have_value(second['draft']['source_text'])
                assert any(url.endswith(first['strategy_id']) for url in failures)
                await page.unroute_all(behavior='wait')
                save_started = asyncio.Event(); save_release = asyncio.Event(); save_finished = asyncio.Event(); releases.append(save_release)
                async def save_response(route):
                    response = await route.fetch()
                    assert response.status == 200
                    save_started.set()
                    await save_release.wait()
                    try: await route.fulfill(response=response)
                    finally: save_finished.set()
                await page.route('**/v1/user-strategies/' + second['strategy_id'] + '/draft', save_response)
                submitted = '# submitted before newer edits'
                newer = submitted + '\n# do not erase this later edit'
                await editor.fill(submitted)
                await page.get_by_role('button', name='保存', exact=True).click()
                await asyncio.wait_for(save_started.wait(), 3)
                await editor.fill(newer)
                save_release.set(); await asyncio.wait_for(save_finished.wait(), 3)
                await expect(page.get_by_text('当前有较新的未保存编辑', exact=False)).to_be_visible()
                await expect(editor).to_have_value(newer)
                async with httpx.AsyncClient() as client:
                    persisted = (await client.get(app.api_url + '/v1/user-strategies/' + second['strategy_id'])).json()['strategy']
                    assert persisted['draft']['source_text'] == submitted
                await page.unroute_all(behavior='wait')
                await page.get_by_role('button', name='保存', exact=True).click()
                await expect(page.get_by_text('草稿已保存；修改后需要重新校验。', exact=True)).to_be_visible()
                async with httpx.AsyncClient() as client:
                    assert (await client.get(app.api_url + '/v1/user-strategies/' + second['strategy_id'])).json()['strategy']['draft']['source_text'] == newer
                # A committed save for B must not replace A after navigation.
                save_started.clear(); save_release.clear(); save_finished.clear()
                await page.route('**/v1/user-strategies/' + second['strategy_id'] + '/draft', save_response)
                await editor.fill('# B committed while switching to A')
                await page.get_by_role('button', name='保存', exact=True).click()
                await asyncio.wait_for(save_started.wait(), 3)
                await page.get_by_role('button').filter(has=page.get_by_text(first['name'], exact=True)).click()
                await expect(editor).to_have_value(first['draft']['source_text'])
                save_release.set(); await asyncio.wait_for(save_finished.wait(), 3)
                await expect(editor).to_have_value(first['draft']['source_text'])
                assert any(url.endswith(second['strategy_id'] + '/draft') for url in failures)
            finally:
                for release in releases: release.set()
                await browser.close()


@pytest.mark.browser
@pytest.mark.integration
async def test_strategy_accounts_and_validation_are_scoped_to_current_input(fresh_database_url, tmp_path):
    from playwright.async_api import async_playwright, expect
    directory = Path(__file__).resolve().parents[2] / 'var/validation/s08-strategy-accounts'
    async with browser_app(fresh_database_url, tmp_path, directory) as app:
        first, _ = await seed(app)
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL', 'msedge'), headless=True)
            release = asyncio.Event()
            try:
                page = await browser.new_page()
                page.on('dialog', lambda dialog: dialog.accept()); started = asyncio.Event(); finished = asyncio.Event(); validations = []
                failures = []; page.on('requestfailed', lambda request: failures.append(request.url))
                async def connections(route):
                    await route.fulfill(json={'connections': [{'connection_id': value, 'display_name': value,
                        'state': 'ENABLED', 'execution_mode': 'PAPER', 'broker_id': 'paper'} for value in ('connection_a', 'connection_b')]})
                async def accounts(route):
                    old = '/connection_a/' in route.request.url
                    if old: started.set(); await release.wait()
                    try: await route.fulfill(json={'accounts': [{'account_binding_id': 'account_a' if old else 'account_b',
                        'account_alias': 'ACCOUNT_A' if old else 'ACCOUNT_B', 'state': 'ENABLED'}]})
                    finally:
                        if old: finished.set()
                await page.route('**/v1/trading/connections', connections)
                await page.route('**/v1/trading/connections/*/accounts', accounts)
                await page.goto(app.web_url + '/strategies')
                await page.get_by_role('button').filter(has=page.get_by_text(first['name'], exact=True)).click()
                await page.get_by_role('button',name='运行通道',exact=True).click()
                await page.get_by_label('运行通道', exact=False).select_option('PAPER')
                await page.get_by_label('交易连接', exact=False).select_option('connection_a')
                await asyncio.wait_for(started.wait(), 3)
                await page.get_by_label('交易连接', exact=False).select_option('connection_b')
                await expect(page.get_by_label('交易账户', exact=False)).to_contain_text('ACCOUNT_B')
                release.set(); await asyncio.wait_for(finished.wait(), 3)
                await expect(page.get_by_label('交易账户', exact=False)).not_to_contain_text('ACCOUNT_A')
                assert any('/connection_a/accounts' in url for url in failures)
                await page.unroute_all(behavior='wait')
                started.clear(); release.clear(); finished.clear()
                async def save_response(route):
                    response = await route.fetch(); started.set(); await release.wait()
                    try: await route.fulfill(response=response)
                    finally: finished.set()
                async def validate(route):
                    validations.append(route.request.url); await route.continue_()
                await page.route('**/v1/user-strategies/*/draft', save_response)
                await page.route('**/v1/user-strategies/*/validate', validate)
                await page.get_by_role('button',name='编辑',exact=True).click()
                editor = page.get_by_label('Python 策略代码')
                await editor.fill('# validation request source')
                await page.get_by_role('button', name='校验', exact=True).click()
                await asyncio.wait_for(started.wait(), 3)
                await editor.fill('# newer source must not be reported validated')
                release.set(); await asyncio.wait_for(finished.wait(), 3)
                await expect(page.get_by_text('当前编辑变化，尚未校验', exact=False)).to_be_visible()
                assert not validations
                await expect(page.get_by_role('button', name='发布版本', exact=True)).to_be_disabled()
                # A pending selected-strategy read must also abort on unmount.
                await page.unroute_all(behavior='wait')
                started.clear(); release.clear(); finished.clear()
                async def selection(route):
                    response = await route.fetch(); started.set(); await release.wait()
                    try: await route.fulfill(response=response)
                    finally: finished.set()
                await page.route('**/v1/user-strategies/' + first['strategy_id'], selection)
                await page.get_by_role('button').filter(has=page.get_by_text(first['name'], exact=True)).click()
                await asyncio.wait_for(started.wait(), 3)
                await page.get_by_role('link', name='工作台', exact=True).first.click(); await page.wait_for_url('**/workspace')
                await page.get_by_role('heading', name='工作台', exact=True).wait_for()
                release.set(); await asyncio.wait_for(finished.wait(), 3)
                async with asyncio.timeout(3):
                    while not any(url.endswith(first['strategy_id']) for url in failures):
                        await asyncio.sleep(.05)
                assert any(url.endswith(first['strategy_id']) for url in failures)
            finally:
                release.set(); await browser.close()
