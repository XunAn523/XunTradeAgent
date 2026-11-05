from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
from platforms.factor_hub.application.mvp_research_service import MvpResearchService,ResearchEngineUnavailableError


async def test_memory_baseline_is_calculation_only_and_cannot_publish():
    bars=AnalysisInputGateway._builtin_replay_bars('EQUITY:CN.SSE:600519',CanonicalTimeframe.D1,60)
    service=MvpResearchService(SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(bars=bars))),None)
    run=await service.create_factor_run('parquet_replay',bars[0].instrument_id,CanonicalTimeframe.D1,60)
    assert len(run['candidates'])==3
    assert all(item['state']=='DRAFT' and item['validation_state']=='NOT_RUN' and item['validation_origin']=='LEGACY'
               and not item['can_publish'] for item in run['candidates'])
    with pytest.raises(MiningConflict):
        await service.publish_factor(run['candidates'][0]['factor_id'])
    assert all(item['state']=='DRAFT' for item in await service.list_factors())


async def test_installed_optional_runtime_does_not_enable_new_alpha_search(monkeypatch):
    import platforms.factor_hub.application.mvp_research_service as module
    monkeypatch.setattr(module,'alpha_master_profile',lambda:SimpleNamespace(to_dict=lambda:{'engine_id':'alpha_master_rl_v1','status':'READY'}))
    catalog=MvpResearchService.engine_catalog()
    assert catalog[1]['runtime_availability']=='READY' and catalog[1]['status']=='UNAVAILABLE'
    assert catalog[1]['protocol_status']=='NOT_ENABLED'
    assert MvpResearchService.capabilities()['publication_enabled'] is False
    service=MvpResearchService(None,None)
    with pytest.raises(ResearchEngineUnavailableError,match='NOT_ENABLED'):
        await service.create_factor_run('parquet_replay','EQUITY:CN.SSE:600519',CanonicalTimeframe.D1,60,engine_id='alpha_master_rl_v1')


async def test_legacy_reference_never_falls_back_to_another_revision():
    from platforms.factor_hub.application.postgres_research_service import PostgresResearchService
    service=object.__new__(PostgresResearchService)
    latest={'factor_id':'fixed-factor','revision':2}
    service._read_json_artifact=AsyncMock(side_effect=[None,latest])
    assert await service._read_factor_revision_artifact('fixed-factor',1) is None
    service._read_json_artifact=AsyncMock(side_effect=[None,latest])
    assert await service._read_factor_revision_artifact('fixed-factor',2)==latest


async def test_legacy_alpha_or_unknown_engine_never_uses_baseline_formula_matching():
    from platforms.factor_hub.application.postgres_research_service import PostgresResearchService
    service=object.__new__(PostgresResearchService)
    service.get_strategy=AsyncMock(return_value={'state':'ACTIVE','factor_id':'fixed-factor','factor_revision':1})
    service._snapshots=SimpleNamespace(create=AsyncMock(side_effect=AssertionError('unsupported engine must not read new data')))
    for engine in ('alpha_master_rl_v1',None):
        service._read_factor_revision_artifact=AsyncMock(return_value={'factor_id':'fixed-factor','revision':1,
            'engine_id':engine,'formula':'EMA_SPREAD(CLOSE, 6, 20)'})
        with pytest.raises(ValueError,match='different factor engine'):
            await service.evaluate_strategy('strategy')
    service._snapshots.create.assert_not_awaited()
