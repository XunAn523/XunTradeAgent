"""Actual owned loopback HTTP, including continuous heartbeats and cancellation."""
import asyncio
from contextlib import asynccontextmanager
import json
import time

import pytest

from platforms.agent_trading_hub.adapters.llm.http_transport import (
    MAX_FRAME_BYTES, MAX_RESPONSE_BYTES, MAX_VISIBLE_BYTES, ModelHttpResponseError,
    ModelHttpTransport, ModelStreamFrames, decode_json_object,
)
from tests.contract.test_agent_output_validation import canonical_outputs


def frame(content=None, hidden=None):
    delta = {}
    if content is not None: delta['content'] = content
    if hidden is not None: delta['reasoning_content'] = hidden
    value = json.dumps({'id': 'controlled-response', 'choices': [{'delta': delta}]}, ensure_ascii=False)
    index = value.index('"choices"')
    return ('data:' + value[:index] + '\r\ndata: ' + value[index:] + '\r\n\r\n').encode()


@asynccontextmanager
async def model_server():
    state = {'started': [], 'closed': [], 'authorized': []}
    release = asyncio.Event(); tasks = set()
    async def handle(reader, writer):
        task = asyncio.current_task(); tasks.add(task); mode = 'unknown'
        try:
            header = (await reader.readuntil(b'\r\n\r\n')).decode()
            headers = dict(line.split(': ', 1) for line in header.split('\r\n')[1:] if ': ' in line)
            payload = json.loads(await reader.readexactly(int(headers['Content-Length'])))
            mode = payload['model']; state['started'].append(mode)
            state['authorized'].append(headers.get('Authorization') == 'Bearer controlled-secret')
            if mode == 'header-stall': await reader.read(); return
            if mode in {'http-error', 'http-error-secret'}:
                body = json.dumps({'message': 'controlled-secret' if mode == 'http-error-secret' else 'controlled unavailable'}).encode()
                writer.write(b'HTTP/1.1 503 Unavailable\r\nContent-Length: ' + str(len(body)).encode() + b'\r\n\r\n' + body)
                await writer.drain(); return
            content_type = b'text/plain' if mode == 'bad-type' else b'text/event-stream'
            writer.write(b'HTTP/1.1 200 OK\r\nContent-Type: ' + content_type + b'\r\nTransfer-Encoding: chunked\r\n\r\n')
            await writer.drain()
            async def send(data):
                writer.write(hex(len(data))[2:].encode() + b'\r\n' + data + b'\r\n'); await writer.drain()
            if mode == 'valid':
                await send(frame(hidden='synthetic hidden reasoning'))
                for byte in frame('{"text":"中文",'):
                    await send(bytes([byte]))
                await release.wait()
                await send(frame('"value":1}'))
                await send(b'data: [DONE]\n\n')
            elif mode in {'idle', 'caller-cancel', 'bad-type'}:
                await send(b': connected\n\n'); await reader.read(); return
            elif mode == 'heartbeat':
                disconnected = asyncio.create_task(reader.read())
                try:
                    while not disconnected.done(): await send(b': heartbeat\n\n'); await asyncio.sleep(.01)
                finally:
                    disconnected.cancel(); await asyncio.gather(disconnected, return_exceptions=True)
                return
            elif mode == 'oversize-frame': await send(b'data: ' + b'x' * (MAX_FRAME_BYTES + 1))
            elif mode == 'oversize-body':
                block = b': controlled comment\n\n' * 256
                for _ in range(MAX_RESPONSE_BYTES // len(block) + 2): await send(block)
            elif mode == 'oversize-output':
                for _ in range(MAX_VISIBLE_BYTES // 65536 + 1): await send(frame('x' * 65536))
            elif mode == 'invalid-utf8': await send(b'data: \xff\n\n')
            elif mode == 'truncated': await send(b'data: {"choices": [\n')
            if mode in {'valid', 'truncated'}:
                writer.write(b'0\r\n\r\n'); await writer.drain()
            else:
                await reader.read()
        except (ConnectionError, asyncio.IncompleteReadError, OSError):
            pass
        finally:
            state['closed'].append(mode); tasks.discard(task)
            writer.close()
            try: await writer.wait_closed()
            except (ConnectionError, OSError): pass
    server = await asyncio.start_server(handle, '127.0.0.1', 0)
    try:
        yield 'http://127.0.0.1:' + str(server.sockets[0].getsockname()[1]) + '/chat/completions', state, release
    finally:
        release.set(); server.close(); await server.wait_closed()
        for task in tuple(tasks): task.cancel()
        await asyncio.gather(*tuple(tasks), return_exceptions=True)


def test_model_frames_and_json_have_explicit_protocol_budgets():
    parser = ModelStreamFrames(); values = []
    for byte in frame('中文'): values.extend(parser.push(bytes([byte])))
    parser.finish()
    assert decode_json_object(values[0])['choices'][0]['delta']['content'] == '中文'
    for text in ('{"a":1,"a":2}', '{"value":NaN}', '{"value":1e999}', '[]',
            r'{"value":"\u0000"}', r'{"\ud800":1}', r'{"value":"\udfff"}'):
        with pytest.raises(ValueError): decode_json_object(text)
    for value in ({'items': [None] * 10001},):
        with pytest.raises(ValueError): decode_json_object(json.dumps(value))
    deep = {}
    for _ in range(40): deep = {'child': deep}
    with pytest.raises(ValueError): decode_json_object(json.dumps(deep))


@pytest.mark.parametrize('ending', [b'\n', b'\r\n', b'\r'])
def test_model_frame_boundary_counts_split_newlines_and_optional_bom(ending):
    prefix = b'data: {"value":"'; suffix = b'"}' + ending + ending
    wire = prefix + b'x' * (MAX_FRAME_BYTES - len(prefix) - len(suffix)) + suffix
    parser = ModelStreamFrames(); result = parser.push(wire); result.extend(parser.finish())
    assert len(result) == 1
    with pytest.raises(ValueError):
        parser = ModelStreamFrames(); parser.push(prefix + b'x' * (MAX_FRAME_BYTES - len(prefix) - len(suffix) + 1) + suffix); parser.finish()
    parser = ModelStreamFrames(); result = []
    for byte in b'\xef\xbb\xbf' + frame('中文'): result.extend(parser.push(bytes([byte])))
    result.extend(parser.finish())
    assert decode_json_object(result[0])['choices'][0]['delta']['content'] == '中文'


async def test_real_model_http_stream_is_incremental_and_hides_reasoning(monkeypatch):
    monkeypatch.setenv('NO_PROXY', '127.0.0.1,localhost')
    async with model_server() as (url, state, release):
        deltas = []; first = asyncio.Event()
        async def receive(delta): deltas.append(delta.text); first.set()
        transport = ModelHttpTransport(url, 'controlled-secret', 'valid', 3)
        task = asyncio.create_task(transport.complete({'model': 'valid'}, receive))
        try:
            await asyncio.wait_for(first.wait(), 2)
            assert not task.done(), 'Visible output was buffered until EOF'
            assert deltas == ['{"text":"中文",']
            release.set(); response, content = await task
            assert json.loads(content) == {'text': '中文', 'value': 1}
            assert response['reasoning_char_count'] == len('synthetic hidden reasoning')
            assert 'synthetic hidden reasoning' not in content + ''.join(deltas)
            assert state['authorized'] == [True]
        finally:
            release.set()
            if not task.done(): task.cancel(); await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize('mode', ['header-stall', 'idle', 'heartbeat', 'caller-cancel'])
async def test_real_model_deadlines_and_cancellation_close_the_peer_connection(monkeypatch, mode):
    monkeypatch.setenv('NO_PROXY', '127.0.0.1,localhost')
    async with model_server() as (url, state, _):
        transport = ModelHttpTransport(url, 'controlled-secret', mode, .5)
        started = time.monotonic(); task = asyncio.create_task(transport.complete({'model': mode}, None))
        if mode == 'caller-cancel':
            async with asyncio.timeout(2):
                while not state['started']: await asyncio.sleep(.01)
            task.cancel()
            with pytest.raises(asyncio.CancelledError): await task
        else:
            with pytest.raises(TimeoutError): await task
            assert .35 <= time.monotonic() - started < 1.5
        async with asyncio.timeout(2):
            while mode not in state['closed']: await asyncio.sleep(.01)
        assert state['started'] == state['closed'] == [mode]


@pytest.mark.parametrize('mode', ['bad-type', 'oversize-frame', 'oversize-body', 'oversize-output', 'invalid-utf8', 'truncated', 'http-error'])
async def test_real_model_response_limits_close_the_connection(monkeypatch, mode):
    monkeypatch.setenv('NO_PROXY', '127.0.0.1,localhost')
    async with model_server() as (url, state, _):
        transport = ModelHttpTransport(url, 'controlled-secret', mode, 5)
        with pytest.raises(ValueError) as failure: await transport.complete({'model': mode}, None)
        if mode == 'http-error': assert isinstance(failure.value, ModelHttpResponseError) and failure.value.status == 503
        async with asyncio.timeout(2):
            while mode not in state['closed']: await asyncio.sleep(.01)


@pytest.mark.parametrize('mode', ['heartbeat', 'http-error-secret'])
async def test_engine_native_transport_retains_bounded_failure_audit_without_credentials(monkeypatch, canonical_outputs, mode):
    from platforms.agent_trading_hub.adapters.llm.openai_compatible_engine import OpenAICompatibleTwoStageEngine
    from platforms.agent_trading_hub.ports.analysis_engine import IncrementalAnalysisContext
    from platforms.shared.kernel.errors import AgentModelUnavailableError
    monkeypatch.setenv('NO_PROXY', '127.0.0.1,localhost')
    async with model_server() as (url, state, _):
        engine = OpenAICompatibleTwoStageEngine(base_url=url, api_key='controlled-secret', model=mode,
            timeout_seconds=.5, max_retries=0)
        with pytest.raises(AgentModelUnavailableError) as failure:
            await engine.diagnose(canonical_outputs[0], 'controlled native HTTP fault', IncrementalAnalysisContext())
        assert failure.value.details['engine_audit']['stage'] == 'stage1'
        assert len(failure.value.details['engine_audit']['attempts']) == 1
        assert 'controlled-secret' not in json.dumps(failure.value.details)
        if mode == 'http-error-secret': assert '<redacted>' in failure.value.details['last_error']
        async with asyncio.timeout(2):
            while mode not in state['closed']: await asyncio.sleep(.01)
