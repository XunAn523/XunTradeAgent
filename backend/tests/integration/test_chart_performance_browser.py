"""Measured event-to-paint latency in the production-built actual chart."""
import asyncio
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest

from tests.browser_runtime import free_port,ready,stop


@pytest.mark.browser
async def test_ten_thousand_chart_interactions_preserve_raw_input():
    from playwright.async_api import async_playwright,expect
    backend=Path(__file__).resolve().parents[2];frontend=backend.parent/'frontend'
    directory=backend/'var/validation/s08-chart'
    label=os.getenv('XUNTRADE_CHART_MEASUREMENT_LABEL','acceptance')
    assert label in {'baseline','acceptance'}
    assert (directory/'dist/index.html').is_file(),'Run node scripts/build-chart-benchmark.mjs in frontend first'
    url='http://127.0.0.1:'+str(free_port())
    flags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0
    with (directory/'web.log').open('wb') as log:
        process=subprocess.Popen([shutil.which('node'),str(frontend/'node_modules/vite/bin/vite.js'),'preview',
            '--outDir',str(directory/'dist'),'--host','127.0.0.1','--port',url.rsplit(':',1)[1],'--strictPort'],
            cwd=frontend,stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,creationflags=flags)
        try:
            await asyncio.to_thread(ready,url,process)
            async with async_playwright() as playwright:
                browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
                reports=[]
                try:
                    for width,height in ((1440,1100),(390,844)):
                        page=await browser.new_page(viewport={'width':width,'height':height})
                        errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
                        await page.goto(url)
                        chart=page.get_by_role('img',name='受控图表 600519 1m K线图',exact=False)
                        await expect(chart).to_be_visible()
                        raw=await page.evaluate('window.chartBenchmark.serialized')
                        before=hashlib.sha256(raw.encode()).hexdigest()
                        await page.get_by_role('button',name='全部',exact=True).click()
                        # Keep most bars visible, leave room to pan in both directions.
                        await page.get_by_title('放大',exact=True).click()
                        await page.get_by_title('放大',exact=True).click()
                        samples=await page.evaluate('''async () => {
                          const svg=document.querySelector('.interactive-candle-chart__svg');
                          const surface=document.querySelector('.interactive-candle-chart__surface');
                          const afterPaint=()=>new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)));
                          const wheel=[],pan=[];
                          let canvasPaints=0;
                          const originalClear=CanvasRenderingContext2D.prototype.clearRect;
                          CanvasRenderingContext2D.prototype.clearRect=function(...args){canvasPaints++;return originalClear.apply(this,args)};
                          await afterPaint();
                          for(let i=0;i<40;i++) {
                            let rect=svg.getBoundingClientRect();
                            let x=rect.left+rect.width*.45,y=rect.top+rect.height*.25;
                            let start=performance.now();
                            surface.dispatchEvent(new WheelEvent('wheel',{bubbles:true,cancelable:true,clientX:x,clientY:y,deltaY:i%2?120:-120}));
                            await afterPaint();wheel.push(performance.now()-start);
                            rect=svg.getBoundingClientRect();x=rect.left+rect.width*.45;y=rect.top+rect.height*.25;
                            // Trusted down/up are supplied below; synthetic movement cannot capture a pointer.
                            start=performance.now();
                            svg.dispatchEvent(new PointerEvent('pointermove',{bubbles:true,clientX:x+(i%2?8:-8),clientY:y,pointerId:1}));
                            await afterPaint();pan.push(performance.now()-start);
                          }
                          CanvasRenderingContext2D.prototype.clearRect=originalClear;
                          return {wheel,hover:pan,canvasPaints,svgNodes:svg.querySelectorAll('*').length};
                        }''')
                        # Trusted mouse capture proves actual viewport panning, including React's paint.
                        axes_before=await chart.locator('.interactive-candle-chart__axis').all_text_contents()
                        box=await chart.bounding_box();x=box['x']+box['width']*.4;y=box['y']+box['height']*.25
                        await page.mouse.move(x,y);await page.mouse.down()
                        pan=[]
                        for index in range(40):
                            await page.evaluate('window.chartPanStart=performance.now()')
                            await page.mouse.move(x+(index%2)*10,y)
                            elapsed=await page.evaluate('new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(()=>resolve(performance.now()-window.chartPanStart))))')
                            pan.append(elapsed)
                        await page.mouse.up()
                        assert await chart.locator('.interactive-candle-chart__axis').all_text_contents()!=axes_before,'Pan must change the visible data range'
                        after=await page.evaluate('JSON.stringify(window.chartBenchmark.bars)')
                        assert hashlib.sha256(after.encode()).hexdigest()==before and not errors,errors
                        p95=lambda values:sorted(values)[int(len(values)*.95)-1]
                        report={'viewport':[width,height],'bars':10000,'input_sha256':before,'wheel_ms':samples['wheel'],
                            'pan_ms':pan,'hover_ms':samples['hover'],'wheel_p95_ms':p95(samples['wheel']),'pan_p95_ms':p95(pan),
                            'canvas_paints':samples['canvasPaints'],'svg_nodes':samples['svgNodes']}
                        reports.append(report)
                        if label=='acceptance':
                            assert 1<=samples['canvasPaints']<=45,'Hover must not repaint every candle after each wheel update'
                            painted=await page.evaluate('''() => {
                              const canvas=document.querySelector('canvas');
                              const data=canvas.getContext('2d').getImageData(0,0,canvas.width,canvas.height).data;
                              let price=0,volume=0;
                              for(let i=3;i<data.length;i+=4)if(data[i]) {
                                const row=Math.floor(i/4/canvas.width);
                                if(row<canvas.height*.6)price++;
                                if(row>canvas.height*.7)volume++;
                              }
                              return {price,volume};
                            }''')
                            assert painted['price']>1000 and painted['volume']>1000,'A fast blank chart must not pass'
                            await page.get_by_role('button',name='60',exact=True).click()
                            point=await page.evaluate('''() => {
                              const svg=document.querySelector('svg[role="img"]'),point=svg.createSVGPoint();
                              point.x=8+30.5*916/60;point.y=100;
                              const screen=point.matrixTransform(svg.getScreenCTM());
                              return {x:screen.x,y:screen.y,close:Number(window.chartBenchmark.bars[9970].close).toFixed(2)};
                            }''')
                            await page.mouse.move(point['x'],point['y'])
                            await expect(page.locator('.interactive-candle-chart__readout b').nth(3)).to_have_text(point['close'])
                            await page.get_by_title('指标',exact=True).click()
                            for indicator in ('EMA 20','BOLL 20/2','MACD 12/26/9','SAR','VOL MA 20'):
                                await page.get_by_role('button',name=indicator,exact=True).click()
                            await expect(chart.locator('.interactive-candle-chart__indicator-macd')).to_be_visible()
                            await page.get_by_role('button',name='60',exact=True).click()
                            await page.get_by_title('按住左键绘制趋势线',exact=True).click()
                            box=await chart.bounding_box();x=box['x']+box['width']*.2;y=box['y']+box['height']*.2
                            await page.mouse.move(x,y);await page.mouse.down();await page.mouse.move(x+35,y+15);await page.mouse.up()
                            await expect(chart.locator('.interactive-candle-chart__trendline')).to_have_count(1)
                            await page.get_by_title('清除本地标注',exact=True).click()
                            await expect(chart.locator('.interactive-candle-chart__trendline')).to_have_count(0)
                            assert hashlib.sha256((await page.evaluate('JSON.stringify(window.chartBenchmark.bars)')).encode()).hexdigest()==before
                        await page.screenshot(path=str(directory/(label+'-chart-'+str(width)+'.png')),full_page=True)
                        await page.close()
                    (directory/(label+'.json')).write_text(json.dumps(reports,indent=2),encoding='utf-8')
                    if label=='acceptance':
                        assert all(row['wheel_p95_ms']<=100 and row['pan_p95_ms']<=100 for row in reports),reports
                finally:await browser.close()
        finally:await asyncio.to_thread(stop,process)
