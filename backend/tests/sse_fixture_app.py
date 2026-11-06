"""Owned HTTP stream faults for browser transport acceptance; no model calls."""
import asyncio
import json
import os

from fastapi import FastAPI,Request,Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

app=FastAPI()
app.add_middleware(CORSMiddleware,allow_origins=[os.environ['CORS_ALLOWED_ORIGINS']],
    allow_methods=['GET'],allow_headers=['Accept','X-Request-ID'])
started={};closed={};requests=[]


@app.get('/healthz')
async def health():return {'status':'alive'}


@app.get('/acceptance/streams')
async def statistics():return {'started':started,'closed':closed,'requests':requests}


def event(run,sequence):
    return {'event_id':'controlled-'+str(sequence),'run_id':run,'sequence':sequence,'timestamp':'2026-11-06T02:00:00Z',
        'type':'phase_changed','correlation_id':'controlled-correlation','payload':{'state':'diagnosing','text':'中文'+str(sequence)}}


@app.get('/v1/runs/{run_id}/events')
async def stream(request:Request,run_id:str,after:str|None=None):
    started[run_id]=started.get(run_id,0)+1
    requests.append({'run_id':run_id,'after':after,'request_id':request.headers.get('x-request-id')})
    if run_id=='header-stall':
        try:
            while not await request.is_disconnected():await asyncio.sleep(.02)
            return Response(status_code=204)
        finally:closed[run_id]=closed.get(run_id,0)+1
    async def body():
        try:
            if run_id=='idle':
                yield b': connected\n\n'
                await asyncio.sleep(3600)
            elif run_id=='oversize':yield b'data: '+b'x'*(256*1024+1)
            elif run_id=='invalid-utf8':yield b'data: \xff\n\n'
            else:
                for sequence in (1,2):
                    if after=='controlled-1' and sequence==1:continue
                    value=event(run_id,sequence)
                    text=json.dumps(value,ensure_ascii=False,separators=(',',':'))
                    index=text.index('"payload"')
                    wire=(f'id: {value["event_id"]}\r\nevent: phase_changed\r\n'
                        +'data:'+text[:index]+'\r\ndata: '+text[index:]+'\r\n\r\n').encode()
                    for byte in wire:
                        yield bytes([byte]);await asyncio.sleep(.001)
                yield b': end\n\n'
        finally:closed[run_id]=closed.get(run_id,0)+1
    return StreamingResponse(body(),media_type='text/event-stream',headers={'Cache-Control':'no-cache'})
