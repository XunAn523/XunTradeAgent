from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway,AnalysisInputRequest
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.shared.kernel.errors import AgentSourceCapabilityError

async def test_catalog_is_the_actual_fixture_without_public_provider_or_arbitrary_symbols():
    query=SimpleNamespace(execute=AsyncMock(side_effect=AssertionError('Replay must not call a public provider')))
    gateway=AnalysisInputGateway(query);catalog=gateway.replay_catalog()
    assert catalog['data_kind']=='SYNTHETIC_FIXTURE' and catalog['fixture_version']=='builtin-cn-equity-v1'
    assert [r['instrument_id'] for r in catalog['instruments']]==['EQUITY:CN.SSE:600519']
    assert '模拟' in catalog['instruments'][0]['display_name']
    for frame in CanonicalTimeframe:
        snapshot=await gateway.resolve(AnalysisInputRequest('parquet_replay',catalog['instruments'][0]['instrument_id'],frame,14))
        assert snapshot.fixture_version==catalog['fixture_version'] and len(snapshot.closed_bars)==14
        assert all(b.is_closed for b in snapshot.closed_bars)
    with pytest.raises(AgentSourceCapabilityError):
        await gateway.resolve(AnalysisInputRequest('parquet_replay','EQUITY:CN.SSE:600000',CanonicalTimeframe.D1,14))
    catalog['instruments'].clear();assert len(gateway.replay_catalog()['instruments'])==1
    query.execute.assert_not_called()

def test_api_exposes_fixture_selection_without_claiming_a_market_provider():
    from fastapi.testclient import TestClient
    from apps.api.src.main import create_app
    with TestClient(create_app()) as client:
        response=client.get('/v1/capabilities');assert response.status_code==200
        catalog=response.json()['replay_catalog'];assert catalog['data_kind']=='SYNTHETIC_FIXTURE'
        providers=client.get('/v1/market/providers').json()['providers']
        assert 'parquet_replay' not in {p['provider_id'] for p in providers}

def test_worker_runtime_identity_includes_optional_runtime_but_not_model_secret(tmp_path,monkeypatch):
    from scripts.worker_runtime import settings_hash
    monkeypatch.delenv('XUNTRADE_ALPHA_PYTHON',raising=False);monkeypatch.delenv('XUNTRADE_ALPHA_BUNDLE',raising=False)
    original=settings_hash(tmp_path)
    monkeypatch.setenv('XUNTRADE_ALPHA_PYTHON','owned-python-A');first=settings_hash(tmp_path);assert first!=original
    monkeypatch.setenv('XUNTRADE_ALPHA_BUNDLE','owned-bundle-A');second=settings_hash(tmp_path);assert second!=first
    monkeypatch.setenv('AGENT_LLM_API_KEY','dummy-not-a-real-credential');assert settings_hash(tmp_path)==second
