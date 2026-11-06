"""Cancellable, bounded model SSE over native async HTTP."""
from __future__ import annotations

import asyncio
from contextlib import aclosing
import json
import math
import ssl
from typing import Any
from urllib.parse import urlsplit
from urllib.request import getproxies, proxy_bypass

import httpx

from platforms.agent_trading_hub.ports.analysis_engine import EngineProgressCallback, EngineStreamDelta

MAX_FRAME_BYTES = 256 * 1024
MAX_RESPONSE_BYTES = 4 * 1024 * 1024
MAX_VISIBLE_BYTES = 1024 * 1024


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        key.encode('utf-8')
        if '\0' in key: raise ValueError('NUL in model JSON key')
        if key in result: raise ValueError('Duplicate model JSON key')
        result[key] = value
    return result


def _invalid_constant(_text):
    raise ValueError('Non-finite model JSON value')


def _float(text):
    value = float(text)
    if not math.isfinite(value): raise ValueError('Non-finite model JSON value')
    return value


def decode_json_object(text: str) -> dict[str, Any]:
    if len(text.encode('utf-8')) > MAX_VISIBLE_BYTES: raise ValueError('Model JSON exceeds output budget')
    try:
        value = json.loads(text, object_pairs_hook=_pairs, parse_constant=_invalid_constant, parse_float=_float)
    except RecursionError as error: raise ValueError('Model JSON exceeds depth budget') from error
    if not isinstance(value, dict): raise ValueError('Model response must be a JSON object')
    pending = [(value, 1)]; nodes = 0
    while pending:
        item, depth = pending.pop(); nodes += 1
        if depth > 32 or nodes > 10000: raise ValueError('Model JSON exceeds structure budget')
        if isinstance(item, str):
            item.encode('utf-8')
            if '\0' in item: raise ValueError('NUL in model JSON value')
        if isinstance(item, dict): pending.extend((child, depth + 1) for child in item.values())
        elif isinstance(item, list): pending.extend((child, depth + 1) for child in item)
    return value


class ModelStreamFrames:
    """Incremental UTF-8 data frames, counting both bytes of split CRLF."""
    def __init__(self):
        self.line = bytearray(); self.data = []; self.size = 0; self.after_cr = False; self.first_line = True

    def _end_line(self, frames):
        line = self.line.decode('utf-8'); self.line.clear()
        if self.first_line:
            line = line.removeprefix('\ufeff'); self.first_line = False
        if not line:
            if self.data: frames.append('\n'.join(self.data))
            self.data.clear(); self.size = 0
        elif not line.startswith(':'):
            field, _, value = line.partition(':')
            if field == 'data': self.data.append(value[1:] if value.startswith(' ') else value)

    def _count(self):
        self.size += 1
        if self.size > MAX_FRAME_BYTES: raise ValueError('Model SSE frame exceeds budget')

    def push(self, chunk: bytes) -> list[str]:
        frames = []
        for byte in chunk:
            if self.after_cr:
                self.after_cr = False
                if byte == 10:
                    self._count(); self._end_line(frames); continue
                self._end_line(frames)
            self._count()
            if byte == 13: self.after_cr = True
            elif byte == 10: self._end_line(frames)
            else: self.line.append(byte)
        return frames

    def finish(self) -> list[str]:
        frames = []
        if self.after_cr:
            self.after_cr = False; self._end_line(frames)
        line = self.line.decode('utf-8')
        if self.data or line.partition(':')[0] == 'data': raise ValueError('Model SSE ended with an incomplete frame')
        return frames


async def model_frames(response):
    parser = ModelStreamFrames(); total = 0
    async for raw in response.aiter_raw():
        total += len(raw)
        if total > MAX_RESPONSE_BYTES: raise ValueError('Model response exceeds byte budget')
        for text in parser.push(raw): yield text
    for text in parser.finish(): yield text


class ModelHttpResponseError(ValueError):
    def __init__(self, status: int, body: str):
        self.status = status; self.body = body
        super().__init__(f'Model HTTP {status}')


class ModelHttpTransport:
    def __init__(self, endpoint: str, api_key: str, model: str, timeout_seconds: float):
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0: raise ValueError('Model timeout must be finite and positive')
        self.endpoint = endpoint; self.api_key = api_key; self.model = model; self.timeout = timeout_seconds

    def _client(self):
        # Keep urllib's environment/Windows proxy and bypass selection, and the
        # same standard-library trust roots. Never disable TLS verification.
        parts = urlsplit(self.endpoint)
        proxies = getproxies()
        proxy = None if proxy_bypass(parts.netloc) else proxies.get(parts.scheme) or proxies.get('all')
        return httpx.AsyncClient(proxy=proxy, trust_env=False, verify=ssl.create_default_context(),
            timeout=self.timeout, follow_redirects=False, limits=httpx.Limits(max_connections=1, max_keepalive_connections=0))

    async def complete(self, payload: dict[str, Any], on_progress: EngineProgressCallback | None):
        async with asyncio.timeout(self.timeout):
            async with self._client() as client:
                async with client.stream('POST', self.endpoint, json=payload, headers={
                    'Authorization': f'Bearer {self.api_key}', 'Accept': 'text/event-stream', 'Accept-Encoding': 'identity',
                }) as response:
                    if response.status_code != 200:
                        body = bytearray()
                        async for chunk in response.aiter_raw(8192):
                            body.extend(chunk[:16384 - len(body)])
                            if len(body) >= 16384: break
                        raise ModelHttpResponseError(response.status_code, body.decode('utf-8', errors='replace'))
                    if response.headers.get('content-type', '').split(';')[0].strip().lower() != 'text/event-stream':
                        raise ValueError('Model response is not an SSE stream')
                    if response.headers.get('content-encoding', 'identity').lower() not in {'', 'identity'}:
                        raise ValueError('Model response ignores identity encoding')
                    visible_bytes = reasoning_count = 0
                    parts = []; identifier = ''; model = self.model; usage = {}
                    async with aclosing(model_frames(response)) as frames:
                        async for text in frames:
                            if not text.strip(): continue
                            if text.strip() == '[DONE]': break
                            chunk = decode_json_object(text)
                            identifier = str(chunk.get('id') or identifier); model = str(chunk.get('model') or model)
                            if isinstance(chunk.get('usage'), dict): usage = chunk['usage']
                            choices = chunk.get('choices')
                            if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict): continue
                            delta = choices[0].get('delta')
                            if not isinstance(delta, dict): continue
                            hidden = delta.get('reasoning_content')
                            if isinstance(hidden, str): reasoning_count += len(hidden)
                            content = delta.get('content')
                            if isinstance(content, str) and content:
                                visible_bytes += len(content.encode('utf-8'))
                                if visible_bytes > MAX_VISIBLE_BYTES: raise ValueError('Model visible output exceeds budget')
                                parts.append(content)
                                if on_progress is not None: await on_progress(EngineStreamDelta(channel='content', text=content))
                    content = ''.join(parts)
                    if not content.strip(): raise ValueError('Model stream contains no visible JSON content')
                    return {'id': identifier, 'model': model, 'usage': usage, 'reasoning_char_count': reasoning_count}, content
