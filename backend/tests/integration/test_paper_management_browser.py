"""Actual API/PG, lost acknowledgement and immutable signal/order navigation."""
import os
from pathlib import Path

import pytest

from tests.browser_runtime import browser_app
from tests.integration.test_paper_strategy_bindings import bindings,publish
from tests.integration.test_paper_strategy_routing import routing,incoming


@pytest.mark.browser
@pytest.mark.integration
async def test_paper_management_lost_ack_fixed_revision_pause_restart_and_audit(routing,fresh_database_url,monkeypatch):
    from playwright.async_api import async_playwright,expect
    r=routing
    await r.service.set_state(r.binding['binding_id'],'PAUSED',key='fixture-pause-original-binding')
    source=r.source.replace('ctx.close > ctx.ema(20)','ctx.close >= 20').replace('ctx.close < ctx.ema(20)','ctx.close < 20').replace('time_in_force="DAY"','time_in_force="GTC"')
    strategy_id=await publish(r.authoring,source)
    monkeypatch.setenv('TRADING_STATE_BACKEND','postgres')
    monkeypatch.setenv('PAPER_STRATEGY_ROUTING_ENABLED','1')
    directory=Path(__file__).resolve().parents[2]/'var/validation/s07-paper-management'
    async with browser_app(fresh_database_url,r.service.snapshots._artifact_store._root,directory) as app:
        async with async_playwright() as playwright:
            browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            try:
                page=await browser.new_page(viewport={'width':1440,'height':1100})
                keys=[]
                async def lose_first_ack(route):
                    keys.append(route.request.headers['idempotency-key'])
                    if len(keys)==1:
                        response=await route.fetch()
                        assert response.status==201,await response.text()
                        await route.abort('connectionfailed')
                    else:await route.continue_()
                await page.route('**/v1/paper-strategies',lambda route:lose_first_ack(route) if route.request.method=='POST' else route.continue_())
                await page.goto(app.web_url+'/paper?strategy='+strategy_id+'&revision=1')
                await page.get_by_label('选择初始历史快照',exact=True).select_option(r.seed)
                enable=page.get_by_role('button',name='审批并启用 Paper',exact=True)
                await expect(enable).to_be_enabled()
                await enable.click()
                await expect(page.get_by_test_id('paper-command-notice')).to_contain_text('无法连接 API')
                await enable.click()
                await expect(page.get_by_test_id('paper-command-notice')).to_contain_text('固定版本已启用')
                assert len(keys)==2 and keys[0]==keys[1]
                row=await r.connection.fetchrow('select * from strategy.paper_execution_bindings where strategy_id=$1::uuid',strategy_id)
                binding_id=str(row['binding_id'])
                assert await r.connection.fetchval('select count(*) from strategy.paper_route_commands where response_json->\'binding\'->>\'binding_id\'=$1',binding_id)==1
                selected=page.get_by_test_id('paper-binding-'+binding_id)
                await selected.get_by_role('button',name='暂停自动执行',exact=True).click()
                await expect(page.get_by_test_id('paper-command-notice')).to_contain_text('已暂停')
                await selected.get_by_role('button',name='恢复自动执行',exact=True).click()
                await expect(page.get_by_test_id('paper-command-notice')).to_contain_text('固定版本已启用')
                resumed=await r.connection.fetchval('select effective_from from strategy.paper_execution_bindings where binding_id=$1::uuid',binding_id)
                assert resumed>row['effective_from']
                await app.restart_api();await page.reload()
                await expect(selected).to_contain_text('ACTIVE',timeout=15000)
                # Controlled historical simulation only: real production approval cannot be backdated.
                await r.connection.execute('update strategy.paper_execution_bindings set effective_from=$2 where binding_id=$1::uuid',binding_id,r.bars[0].open_time)
                result=await r.processor.process(incoming(r.bars[0]))
                signal=result['result']['strategy_signal'];assert signal['order_id']
                await page.get_by_role('button',name='查看信号证据',exact=True).click(timeout=10000)
                detail=page.get_by_test_id('paper-signal-detail')
                await expect(detail).to_contain_text(signal['signal_id'])
                await expect(detail).to_contain_text(signal['input_hash'])
                await detail.get_by_role('link',name='定位关联订单',exact=True).click()
                order=page.get_by_test_id('paper-order-'+signal['order_id'])
                await expect(order).to_contain_text('ACCEPTED')
                await order.get_by_role('link',name='查看原策略信号',exact=True).click()
                await expect(detail).to_contain_text(signal['signal_id'])
                await order.get_by_role('button',name='撤销剩余委托',exact=True).click()
                await expect(page.get_by_test_id('paper-order-notice')).to_contain_text('撤单已确认')
                await expect(order).to_contain_text('CANCELLED')
                assert await r.connection.fetchval('select count(*) from trading.orders')==1
                assert await r.connection.fetchval('select count(*) from trading.fills')==0
                await page.screenshot(path=str(directory/'paper-desktop.png'),full_page=True)
                await page.set_viewport_size({'width':390,'height':844})
                await page.screenshot(path=str(directory/'paper-mobile.png'),full_page=True)
            finally:await browser.close()
