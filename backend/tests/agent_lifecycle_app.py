"""Real Agent/PG app with owned transport faults and a delayed local engine."""
import asyncio
from contextlib import asynccontextmanager
import json

from fastapi import Request
from fastapi.responses import StreamingResponse

from apps.api.src.main import create_app
from platforms.agent_trading_hub.adapters.pa_agent.deterministic_engine import DeterministicPAEngine

app = create_app()
mode = 'endless'
requests = []
closed = 0
reads = 0


class DelayedEngine(DeterministicPAEngine):
    async def diagnose(self, *args, **kwargs):
        await asyncio.sleep(4 if mode == 'slow' else .8)
        return await super().diagnose(*args, **kwargs)

    async def decide(self, *args, **kwargs):
        await asyncio.sleep(4 if mode == 'slow' else .8)
        return await super().decide(*args, **kwargs)


original_lifespan = app.router.lifespan_context


@asynccontextmanager
async def lifespan(application):
    async with original_lifespan(application):
        application.state.agent_services.runs._engine = DelayedEngine()
        yield


app.router.lifespan_context = lifespan
app.router.routes[:] = [route for route in app.router.routes
    if getattr(route, 'path', '') not in {'/v1/runs/{run_id}/events', '/v1/runs/{run_id}',
        '/v1/market/providers', '/v1/market/instruments'}]


@app.get('/v1/market/providers')
async def providers():
    return {'providers': [{'provider_id': 'parquet_replay', 'status': 'ENABLED', 'supports_instrument_search': True}]}


@app.get('/v1/market/instruments')
async def catalog():
    # Only a UI directory fixture; snapshot data still comes from the real
    # content-hashed replay gateway, not this record.
    return {'instruments': [{'instrument_id': 'EQUITY:CN.SSE:600519', 'asset_class': 'EQUITY',
        'venue_id': 'CN.SSE', 'symbol': '600519', 'display_name': '受控回放目录', 'quote_currency': 'CNY',
        'volume_unit': 'SHARE', 'native_timeframes': ['1d'], 'derived_timeframes': []}]}


@app.post('/acceptance/mode/{value}')
async def set_mode(value: str):
    global mode
    assert value in {'endless', 'resume', 'slow', 'wrong-reference'}
    mode = value
    return {'mode': mode}


@app.get('/acceptance/streams')
async def statistics():
    return {'requests': requests, 'closed': closed, 'reads': reads}


@app.get('/v1/runs/{run_id}')
async def get_run(run_id: str):
    global reads
    reads += 1
    run = (await app.state.agent_services.runs.get(run_id)).to_dict()
    if mode == 'wrong-reference':
        run['snapshot'] = {**run['snapshot'], 'snapshot_hash': '0' * 64}
    return {'run': run}


@app.get('/v1/runs/{run_id}/events')
async def stream(request: Request, run_id: str, after: str | None = None):
    requests.append({'run_id': run_id, 'after': after})
    first = mode == 'resume' and after is None

    async def body():
        global closed
        cursor = after
        try:
            # A reconnect may legally repeat its last event. Use the actual
            # stored record, including its original sequence and timestamp.
            if mode == 'resume' and after:
                for event in await app.state.agent_services.runs.events(run_id, None):
                    if event.event_id == after:
                        yield wire(event)
                        break
            while not await request.is_disconnected():
                for event in await app.state.agent_services.runs.events(run_id, cursor):
                    cursor = event.event_id
                    yield wire(event)
                    if first:
                        return
                yield ': keep-alive\n\n'
                await asyncio.sleep(.05)
        finally:
            closed += 1

    return StreamingResponse(body(), media_type='text/event-stream')


def wire(event):
    return f'id: {event.event_id}\nevent: {event.event_type}\ndata: {json.dumps(event.to_dict(), ensure_ascii=False)}\n\n'


# FastAPI may retain included routers as nested routing objects. Explicit test
# overrides must precede them; removing only flat APIRoutes is insufficient.
app.router.routes.sort(key=lambda route: 0 if getattr(route, 'path', '') in {
    '/v1/market/providers', '/v1/market/instruments', '/v1/runs/{run_id}', '/v1/runs/{run_id}/events'} else 1)
