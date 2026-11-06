"""Real Agent API/PG/audit, with controlled two-stage model completions."""
import asyncio
from copy import deepcopy
from dataclasses import replace
import json
from types import SimpleNamespace
from uuid import uuid4
from unittest.mock import AsyncMock

import asyncpg
import httpx
import pytest

from apps.api.src.main import create_app
from platforms.agent_trading_hub.adapters.llm.openai_compatible_engine import OpenAICompatibleTwoStageEngine
from tests.contract.test_agent_output_validation import canonical_outputs


@pytest.fixture
def agent_environment(monkeypatch, fresh_database_url, tmp_path):
    for key, value in {'DATABASE_URL': fresh_database_url, 'AGENT_RUN_BACKEND': 'postgres',
            'AGENT_ANALYSIS_ENGINE': 'deterministic', 'AGENT_LLM_PROVIDERS_JSON': '[]', 'CATALOG_BACKEND': 'seeded',
            'WATCHLIST_BACKEND': 'memory', 'MARKET_CACHE_BACKEND': 'memory', 'MARKET_FACT_STORE': 'disabled',
            'MARKET_INGESTION_BACKEND': 'disabled', 'FACTOR_MINING_ENABLED': '0', 'PAPER_STRATEGY_ROUTING_ENABLED': '0',
            'AGENT_AUDIT_DIR': str(tmp_path / 'agent-audit'), 'ARTIFACT_LOCAL_DIR': str(tmp_path / 'objects')}.items():
        monkeypatch.setenv(key, value)


async def start_run(client, case):
    response = await client.post('/v1/data/snapshots', json={'provider_id': 'parquet_replay',
        'instrument_id': 'EQUITY:CN.SSE:600519', 'timeframe': '1d', 'bar_limit': 80})
    assert response.status_code == 200, response.text
    snapshot = response.json()['snapshot']
    payload = {'mode': 'research', 'thread_id': 'joint-agent', 'snapshot_id': snapshot['snapshot_id'],
        'snapshot_hash': snapshot['snapshot_hash'], 'objective': 'controlled joint acceptance',
        'idempotency_key': 'joint-agent-' + case, 'model_provider_id': 'controlled_model'}
    response = await client.post('/v1/workspaces/joint-agent/runs', json=payload)
    assert response.status_code == 200, response.text
    return response.json()['run']['run_id'], payload


async def completed(client, identifier, audit_path, expected_kind):
    async with asyncio.timeout(6):
        while True:
            response = await client.get('/v1/runs/' + identifier)
            run = response.json()['run']
            if run['state'] in {'completed', 'failed', 'cancelled'} and audit_path.exists():
                document = json.loads(audit_path.read_text(encoding='utf-8'))
                if any(item['artifact_kind'] == expected_kind for item in document['artifacts']): return run
            await asyncio.sleep(.02)


def controlled_engine(canonical_outputs, case, calls):
    _, diagnosis, decision = canonical_outputs
    stage2_attempts = 0
    def completion(request):
        nonlocal stage2_attempts
        prompt = json.loads(request['messages'][1]['content']); calls.append(prompt)
        second = 'validated_stage1_diagnosis' in prompt
        if case == 'timeout' and not second: raise TimeoutError('controlled model deadline')
        if case == 'invalid-json' and not second: return {'choices': [{'message': {'content': '{'}}]}
        value = deepcopy(decision if second else diagnosis)
        if second: stage2_attempts += 1
        if case == 'wrong-profile' and not second: value['source_profile'] = 'LIVE_OBSERVATION'
        if case == 'bad-reference' and second: value['decision_trace'][0]['bar_range'] = 'K81-K1'
        if case == 'missing-stop' and second: value.pop('stop_loss_price')
        if second and (case == 'bad-stop' or case == 'corrected' and stage2_attempts == 1):
            value.update(stop_loss_price='NaN', protection_mode='NO_STOP', take_profits=[])
        return {'choices': [{'message': {'content': json.dumps(value)}}], 'usage': {'total_tokens': 23}}
    return OpenAICompatibleTwoStageEngine(base_url='https://controlled-model.invalid/v1',
        api_key='CONTROLLED_SECRET_DO_NOT_AUDIT', model='controlled-model', request_json=completion,
        max_retries=1 if case == 'corrected' else 0)


@pytest.mark.integration
async def test_two_stage_inputs_route_audit_and_original_receipt_survive_restart(agent_environment,
        fresh_database_url, tmp_path, canonical_outputs):
    calls = []; app = create_app(); payload = None
    async with app.router.lifespan_context(app):
        runs = app.state.agent_services.runs
        runs._model_provider_resolver = SimpleNamespace(resolve=lambda provider: controlled_engine(canonical_outputs, 'corrected', calls))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://controlled-agent') as client:
            identifier, payload = await start_run(client, 'corrected')
            audit_path = tmp_path / 'agent-audit/runs' / (identifier + '.json')
            run = await completed(client, identifier, audit_path, 'engine_audit')
            async with asyncio.timeout(3):
                while len(json.loads(audit_path.read_text(encoding='utf-8'))['artifacts']) < 6: await asyncio.sleep(.02)
            assert run['state'] == 'completed' and run['signal']['status'] == 'research_only'
            assert (await client.get('/v1/trading/orders')).json()['orders'] == []
            assert len(calls) == 3 and calls[0]['snapshot'] == calls[1]['snapshot'] == calls[2]['snapshot']
            assert len(calls[0]['snapshot']['closed_bars']) == 80
            assert calls[0]['snapshot']['snapshot_hash'] == payload['snapshot_hash']
            assert calls[1]['validated_stage1_diagnosis'] == calls[2]['validated_stage1_diagnosis'] == run['diagnosis']
            assert calls[1]['strategy_context'] and [item['strategy_id'] for item in calls[1]['strategy_context']] == run['decision']['strategy_ids']
            assert 'stop_loss_price' in calls[2]['previous_validation_error']
            connection = await asyncpg.connect(fresh_database_url)
            try:
                artifacts = await connection.fetch('select stage,artifact_kind,payload from agent_run_artifacts where run_id=$1', identifier)
                audits = [json.loads(row['payload']) for row in artifacts if row['stage'] == 'stage2' and row['artifact_kind'] == 'engine_audit']
                assert len(audits) == 1 and len(audits[0]['attempts']) == 2
                assert audits[0]['attempts'][0]['validation']['status'] == 'failed'
                assert audits[0]['attempts'][1]['validation']['validation']['status'] == 'passed'
                assert 'CONTROLLED_SECRET_DO_NOT_AUDIT' not in json.dumps([dict(row) for row in artifacts])
                assert 'CONTROLLED_SECRET_DO_NOT_AUDIT' not in audit_path.read_text(encoding='utf-8')
                for change in ({'snapshot_hash': '0'*64}, {'snapshot_id': str(uuid4())}, {'objective': 'different objective'},
                        {'thread_id': 'other-thread'}, {'mode': 'paper'}, {'model_provider_id': 'other-model'}, {'parent_run_id': str(uuid4())}):
                    response = await client.post('/v1/workspaces/joint-agent/runs', json={**payload, **change})
                    assert response.status_code == 409, response.text
                assert await connection.fetchval('select count(*) from analysis_runs') == 1
                assert await connection.fetchval('select count(*) from trading.orders') == 0
            finally: await connection.close()
    # Provider no longer registered; the committed matching receipt still reads
    # the same result before resolver selection, without running either stage.
    restarted = create_app()
    async with restarted.router.lifespan_context(restarted):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=restarted), base_url='http://controlled-agent') as client:
            receipt = await client.post('/v1/workspaces/joint-agent/runs', json=payload)
            assert receipt.status_code == 200 and not receipt.json()['created']
            assert receipt.json()['run'] == run and len(calls) == 3


@pytest.mark.integration
@pytest.mark.parametrize('case,stage,code', [('timeout','stage1','AGENT_MODEL_UNAVAILABLE'),
    ('invalid-json','stage1','AGENT_MODEL_UNAVAILABLE'), ('wrong-profile','stage1','TRADE_SIGNAL_INVALID'),
    ('bad-reference','stage2','TRADE_SIGNAL_INVALID'), ('missing-stop','stage2','TRADE_SIGNAL_INVALID'),
    ('bad-stop','stage2','TRADE_SIGNAL_INVALID')])
async def test_model_faults_persist_terminal_failure_and_attempt_audit(agent_environment, fresh_database_url,
        tmp_path, canonical_outputs, case, stage, code):
    app = create_app(); calls = []
    async with app.router.lifespan_context(app):
        app.state.agent_services.runs._model_provider_resolver = SimpleNamespace(resolve=lambda provider: controlled_engine(canonical_outputs, case, calls))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://controlled-agent') as client:
            identifier, payload = await start_run(client, case)
            path = tmp_path / 'agent-audit/runs' / (identifier + '.json')
            run = await completed(client, identifier, path, 'engine_audit_failed')
            assert run['state'] == 'failed' and run['error']['code'] == code
            assert run['signal'] is None and run['decision'] is None
            assert (await client.get('/v1/trading/orders')).json()['orders'] == []
            assert len(calls) == (1 if stage == 'stage1' else 2)
            if stage == 'stage1': assert run['diagnosis'] is None
            else: assert run['diagnosis'] and run['error']['detail']
            connection = await asyncpg.connect(fresh_database_url)
            try:
                raw = await connection.fetchval("select payload from agent_run_artifacts where run_id=$1 and artifact_kind='engine_audit_failed'", identifier)
                audit = json.loads(raw)
                assert audit['stage'] == stage and len(audit['attempts']) == 1
                assert 'CONTROLLED_SECRET_DO_NOT_AUDIT' not in raw + path.read_text(encoding='utf-8')
                assert await connection.fetchval('select count(*) from trading.orders') == 0
                receipt = await client.post('/v1/workspaces/joint-agent/runs', json=payload)
                assert receipt.status_code == 200 and not receipt.json()['created'] and receipt.json()['run'] == run
                assert len(calls) == (1 if stage == 'stage1' else 2)
            finally: await connection.close()


@pytest.mark.integration
async def test_observation_research_cannot_enter_paper_or_create_orders(agent_environment, fresh_database_url,
        tmp_path, canonical_outputs):
    original, _, _ = canonical_outputs
    bars = tuple(replace(bar, source=replace(bar.source, provider_id='eastmoney_public',
        provider_schema_version='CONTROLLED_OBSERVATION_FIXTURE')) for bar in original.closed_bars)
    app = create_app()
    async with app.router.lifespan_context(app):
        app.state.agent_services.runs._inputs._market_query = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(
            bars=bars, observed_at=bars[-1].close_time, cache_status=SimpleNamespace(value='FRESH'))))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://controlled-agent') as client:
            response = await client.post('/v1/data/snapshots', json={'provider_id': 'eastmoney_public',
                'instrument_id': 'EQUITY:CN.SSE:600519', 'timeframe': '1d', 'bar_limit': 80, 'refresh': False})
            assert response.status_code == 200, response.text
            snapshot = response.json()['snapshot']
            assert snapshot['source_profile'] == 'LIVE_OBSERVATION' and snapshot['replayability'] == 'EPHEMERAL'
            assert not snapshot['allow_order_intent'] and snapshot['allowed_run_modes'] == ['research']
            payload = {'mode': 'research', 'snapshot_id': snapshot['snapshot_id'], 'snapshot_hash': snapshot['snapshot_hash'],
                'objective': 'controlled observation only', 'idempotency_key': 'joint-observation-research'}
            response = await client.post('/v1/workspaces/observation/runs', json=payload)
            assert response.status_code == 200, response.text
            identifier = response.json()['run']['run_id']
            run = await completed(client, identifier, tmp_path / 'agent-audit/runs' / (identifier + '.json'), 'engine_audit')
            assert run['state'] == 'completed' and run['signal']['status'] == 'observation_only'
            assert (await client.get('/v1/trading/orders')).json()['orders'] == []
            blocked = await client.post('/v1/workspaces/observation/runs', json={**payload,
                'mode': 'paper', 'idempotency_key': 'joint-observation-paper-blocked'})
            assert blocked.status_code == 422 and blocked.json()['error']['code'] == 'ANALYSIS_SOURCE_CAPABILITY_MISMATCH'
            connection = await asyncpg.connect(fresh_database_url)
            try:
                assert await connection.fetchval('select count(*) from analysis_runs') == 1
                assert await connection.fetchval('select count(*) from trading.orders') == 0
            finally: await connection.close()
