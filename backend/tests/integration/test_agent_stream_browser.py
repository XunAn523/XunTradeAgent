"""Real browser/owned streaming HTTP, without external models or execution."""
import asyncio
import os
from pathlib import Path
import time

import httpx
import pytest

from tests.browser_runtime import browser_app


@pytest.mark.browser
@pytest.mark.integration
async def test_agent_stream_parser_is_incremental_scoped_and_bounded(fresh_database_url,tmp_path):
    from playwright.async_api import async_playwright
    directory=Path(__file__).resolve().parents[2]/'var/validation/s08-agent-parser'
    async with browser_app(fresh_database_url,tmp_path,directory,app_target='tests.sse_fixture_app:app') as app:
        async with async_playwright() as playwright:
            browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            try:
                page=await browser.new_page();await page.goto(app.web_url+'/workspace')
                result=await page.evaluate('''async () => {
                  const {AgentEventParser}=await import('/src/services/agentEventStream.ts');
                  const encoder=new TextEncoder();
                  const event={event_id:'one',run_id:'scope',sequence:1,timestamp:'2026-11-06T02:00:00Z',type:'phase_changed',correlation_id:'trace',payload:{text:'中文'}};
                  const wire='id: one\\r\\nevent: phase_changed\\r\\ndata:'+JSON.stringify(event)+'\\r\\n\\r\\n';
                  const accepted=[];const parser=new AgentEventParser('scope',value=>accepted.push(value));
                  for(const byte of encoder.encode(wire))parser.push(new Uint8Array([byte]));
                  parser.push(undefined,true);
                  const rejected=[];
                  const check=(name,text,expected='AGENT_EVENT_STREAM_INVALID')=>{
                    const current=new AgentEventParser('scope',()=>{throw new Error('Invalid event was emitted')});
                    try{current.push(encoder.encode(text));current.push(undefined,true);throw new Error('Invalid event was accepted')}
                    catch(error){if(error.code!==expected)throw error;rejected.push(name)}
                  };
                  const record=value=>'data: '+JSON.stringify(value)+'\\n\\n';
                  check('wrong-run',record({...event,run_id:'other'}));
                  check('noninteger-sequence',record({...event,sequence:1.5}));
                  check('wrong-id','id: other\\n'+record(event));
                  check('wrong-type','event: other\\n'+record(event));
                  check('bad-json','data: {\\n\\n');
                  check('oversize','data: '+'x'.repeat(256*1024+1));
                  check('unfinished','data: '+JSON.stringify(event),'AGENT_EVENT_STREAM_INTERRUPTED');
                  let nested={};for(let i=0;i<40;i++)nested={child:nested};
                  check('deep-json',record({...event,payload:nested}));
                  check('infinite-number',record(event).replace('"sequence":1','"sequence":1e309'));
                  check('infinite-payload',record({...event,payload:{number:0}}).replace('"number":0','"number":1e309'));
                  check('node-budget',record({...event,payload:{values:Array(10001).fill(null)}}));
                  const invalid=new AgentEventParser('scope',()=>{});
                  try{invalid.push(new Uint8Array([255]));throw new Error('Invalid UTF-8 accepted')}
                  catch(error){if(error.code!=='AGENT_EVENT_STREAM_INVALID')throw error;rejected.push('invalid-utf8')}
                  return {accepted,rejected};
                }''')
                assert result['accepted'][0]['payload']['text']=='中文'
                assert len(result['accepted'])==1 and len(result['rejected'])==12
                events=await page.evaluate('''async () => {
                  const api=await import('/src/services/agentApi.ts');const all=[];
                  await api.streamAgentRunEvents('valid',{onEvent:event=>all.push(event)});
                  const resumed=[];await api.streamAgentRunEvents('valid',{afterEventId:'controlled-1',onEvent:event=>resumed.push(event)});
                  return {all,resumed};
                }''')
                assert [value['payload']['text'] for value in events['all']]==['中文1','中文2']
                assert [value['sequence'] for value in events['resumed']]==[2]
                async with httpx.AsyncClient() as client:stats=(await client.get(app.api_url+'/acceptance/streams')).json()
                assert len({value['request_id'] for value in stats['requests']})==2
                assert stats['requests'][1]['after']=='controlled-1'
            finally:await browser.close()


@pytest.mark.browser
@pytest.mark.integration
async def test_agent_stream_header_idle_deadlines_and_transport_cleanup(fresh_database_url,tmp_path):
    from playwright.async_api import async_playwright
    directory=Path(__file__).resolve().parents[2]/'var/validation/s08-agent-stream-deadlines'
    async with browser_app(fresh_database_url,tmp_path,directory,app_target='tests.sse_fixture_app:app') as app:
        async with async_playwright() as playwright:
            browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            try:
                page=await browser.new_page();await page.goto(app.web_url+'/workspace')
                for mode,minimum,maximum in [('header-stall',8,16),('idle',12,22),('oversize',0,5),('invalid-utf8',0,5)]:
                    start=time.monotonic()
                    async with asyncio.timeout(maximum+2):
                        result=await page.evaluate('''async mode=>{
                          const api=await import('/src/services/agentApi.ts');
                          try{await api.streamAgentRunEvents(mode,{onEvent:()=>{throw new Error('Unexpected event')}});return {ok:true}}
                          catch(error){return {ok:false,code:error.code}}
                        }''',mode)
                    assert not result['ok']
                    assert result['code']==('AGENT_EVENT_STREAM_TIMEOUT' if mode in {'header-stall','idle'} else 'AGENT_EVENT_STREAM_INVALID')
                    assert minimum<=time.monotonic()-start<maximum
                async with httpx.AsyncClient() as client:
                    async with asyncio.timeout(5):
                        while True:
                            stats=(await client.get(app.api_url+'/acceptance/streams')).json()
                            if all(stats['closed'].get(name)==1 for name in ('header-stall','idle','oversize','invalid-utf8')):break
                            await asyncio.sleep(.02)
                async with asyncio.timeout(3):
                    await page.evaluate('''async () => {
                      const api=await import('/src/services/agentApi.ts');const controller=new AbortController();
                      setTimeout(()=>controller.abort(),150);
                      await api.streamAgentRunEvents('idle',{signal:controller.signal,onEvent:()=>{throw new Error('Unexpected event')}});
                    }''')
            finally:await browser.close()


@pytest.mark.browser
@pytest.mark.integration
async def test_continuous_agent_heartbeats_cannot_extend_a_connection_forever(fresh_database_url,tmp_path):
    from playwright.async_api import async_playwright
    directory=Path(__file__).resolve().parents[2]/'var/validation/s08-agent-stream-lifetime'
    async with browser_app(fresh_database_url,tmp_path,directory,app_target='tests.sse_fixture_app:app') as app:
        async with async_playwright() as playwright:
            browser=await playwright.chromium.launch(channel=os.getenv('XUNTRADE_BROWSER_CHANNEL','msedge'),headless=True)
            try:
                page=await browser.new_page();await page.goto(app.web_url+'/workspace')
                await page.clock.install()
                async def start_stream(empty):
                    await page.evaluate('''async empty => {
                  const api=await import('/src/services/agentApi.ts');const original=window.fetch;
                  const encoder=new TextEncoder();window.__ticks=0;window.__streamResult=null;
                  window.fetch=async (_input,init)=>{
                    const body=new ReadableStream({start(controller){
                      const timer=setInterval(()=>{window.__ticks++;controller.enqueue(empty ? new Uint8Array() : encoder.encode(': keep-alive\\n\\n'))},1000);
                      init.signal.addEventListener('abort',()=>{clearInterval(timer);controller.error(new DOMException('cancelled','AbortError'))},{once:true});
                    }});
                    return new Response(body,{headers:{'Content-Type':'text/event-stream'}});
                  };
                  void api.streamAgentRunEvents('rolling',{onEvent:()=>{throw new Error('Unexpected event')}})
                    .then(()=>{window.__streamResult={ok:true}},error=>{window.__streamResult={ok:false,code:error.code,message:error.message}})
                    .finally(()=>{window.fetch=original});
                    }''',empty)
                for empty,duration,ticks,message in [(False,61000,50,'会话'),(True,16000,10,'读取')]:
                    await start_stream(empty)
                    await page.clock.run_for(duration)
                    result=await page.evaluate('({result:window.__streamResult,ticks:window.__ticks})')
                    assert result['ticks']>=ticks
                    assert result['result']['code']=='AGENT_EVENT_STREAM_TIMEOUT' and message in result['result']['message']
            finally:await browser.close()
