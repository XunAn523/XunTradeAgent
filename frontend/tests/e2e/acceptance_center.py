"""Browser regression against dist with intercepted requests only. No running stack."""
import os
import json
from pathlib import Path
from urllib.parse import urlsplit

from playwright.sync_api import expect, sync_playwright

DIST = Path(os.getenv('ACCEPTANCE_TEST_DIST') or Path(__file__).resolve().parents[2] / 'dist')
ORIGIN = 'http://127.0.0.1:5173'
API = '/v1/quant-workflows/acceptance'
STAMP = '2026-12-28T07:00:00+00:00'


def exercise(browser):
    page = browser.new_page(timezone_id='UTC', locale='zh-CN', service_workers='block')
    errors, calls = [], []
    page.on('pageerror', lambda err: errors.append(str(err)))
    reject = False
    advanced = False

    def intercept(route):
        request = route.request
        path = urlsplit(request.url).path
        cors = {'Access-Control-Allow-Origin': ORIGIN, 'Access-Control-Allow-Headers': '*'}
        if request.method == 'OPTIONS':
            return route.fulfill(status=204, headers=cors)
        if request.method != 'GET':
            errors.append('Unexpected write ' + path)
            return route.abort()
        if request.url == ORIGIN + '/workspace':
            return route.fulfill(path=DIST / 'index.html', content_type='text/html')
        if request.url.startswith(ORIGIN + '/assets/'):
            file = DIST / 'assets' / Path(path).name
            return route.fulfill(path=file, content_type='text/javascript' if file.suffix == '.js' else 'text/css')
        calls.append(path)
        if path == API:
            if reject:
                return route.fulfill(status=403, json={}, headers=cors)
            data = dict(read_only=True, checked_at=STAMP,
                        calendar=dict(state='OK', remaining=80, required=59),
                        flows=[dict(flow='A', state='WAIT', reason='PAPER_ACTUAL_TRADING_DATES_PENDING',
                                    run_id='00000000-0000-4000-9000-000000000001',checked_at=STAMP,
                                    stop_before='2026-12-31T01:30:00Z',calls=1,new_model_calls=0,orders=0,fills=0,
                                    next_close='2026-12-29T07:00:00Z' if advanced else STAMP,
                                    observed=int(advanced), required=3, observer='RUNNING', gates=[],
                                    progress='WAITING_CLOSE',database='EVIDENCE_ONLY',private='SENSITIVE_TEST_FIELD',
                                    timeline=[dict(date='2026-12-28',state='CLOSED' if advanced else 'PENDING')]),
                               dict(flow='PA', state='UNAVAILABLE', reason='EVIDENCE_MISSING',
                                    observer='UNKNOWN', gates=[])])
        elif path == '/v1/quant-workflows/overview':
            data = dict(knowledge=dict(ready=False), environment='PAPER', live_supported=False,
                        flows=[dict(flow='A', enabled=True, state='COMPLETED')])
        elif path == '/v1/workspace/overview':
            data = dict(overview=dict(updated_at=STAMP))
        else:
            data = {}
        return route.fulfill(json=data, headers=cors)

    page.route('**/*', intercept)
    page.goto(ORIGIN + '/workspace')
    expect(page.locator('.workspace-flows summary')).to_contain_text('已完成')
    summary = page.locator('.workspace-acceptance')
    expect(summary).to_contain_text('待验收')
    expect(summary).to_contain_text('证据不可用')
    calls.clear()
    summary.get_by_role('link').click()
    expect(page.locator('.ac-flow')).to_have_count(2)
    expect(page.locator('.ac-flow[data-name=A]')).to_contain_text('15:00:00')
    expect(page.locator('.ac-flow[data-name=PA]')).to_contain_text('未找到')
    expect(page.locator('.ac-flow[data-name=PA] .ac-ledger dd').first).to_have_text('—')
    for width in (1440, 1280, 1000, 768, 390, 320):
        page.set_viewport_size(dict(width=width, height=720))
        assert page.evaluate('document.documentElement.scrollWidth <= innerWidth'), width
    card = page.locator('.ac-flow[data-name=A]')
    expect(card.locator('.ac-database')).to_contain_text('未探测')
    card.locator('.ac-timeline summary').click()
    expect(card.locator('.ac-days')).to_contain_text('待收盘')
    page.get_by_role('button', name='刷新').click()
    expect(page.locator('.ac-center')).to_have_attribute('aria-busy','false')
    expect(card.locator('.ac-compare select')).to_be_disabled()
    advanced = True
    page.get_by_role('button', name='刷新').click()
    expect(card.locator('.ac-days')).to_contain_text('已收盘')
    expect(card.locator('.ac-diff')).to_contain_text('收盘次数')
    with page.expect_download() as download:
        page.locator('.ac-export').click()
    raw = download.value.path().read_text(encoding='utf-8')
    exported = json.loads(raw)
    assert 'SENSITIVE_TEST_FIELD' not in raw and exported['read_only'] is True
    assert exported['flows'][0]['observed'] == 1
    reject = True
    page.get_by_role('button', name='刷新').click()
    expect(page.get_by_role('alert')).to_contain_text('访问受限')
    expect(page.locator('.ac-flow')).to_have_count(0)
    expect(page.locator('.ac-export')).to_have_count(0)
    assert calls == [API]*4, calls
    reject = False
    page.get_by_role('button', name='刷新').click()
    expect(page.locator('.ac-flow')).to_have_count(2)
    page.locator('.ac-context a').click()
    expect(summary).to_contain_text('待验收')
    assert not errors, errors


if __name__ == '__main__':
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel=os.getenv('BROWSER_CHANNEL'), headless=True)
        try:
            exercise(browser)
            print('Workspace, isolated view, responsive layout, access errors and refresh passed.')
        finally:
            browser.close()
