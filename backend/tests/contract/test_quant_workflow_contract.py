import pytest
from pydantic import ValidationError

from platforms.workflow_hub.domain.contracts import Stage, WorkflowRequest, successor


@pytest.mark.parametrize('changes',[{'mode':'live'}, {'source':'PA_AGENT'}, {'allow_order_intent':True},
                                    {'budget':{'max_stage_attempts':0}}, {'timeframe':'1m'}])
def test_workflow_request_cannot_invent_data_or_execution_authority(changes):
    with pytest.raises(ValidationError):
        WorkflowRequest.model_validate({'instrument_id':'EQUITY:CN.SSE:600519',**changes})


def test_combination_precedes_backtest_and_research_cannot_fall_into_paper():
    assert successor(Stage.COMBINATION,'research')==Stage.ASSEMBLY_BACKTEST
    assert successor(Stage.INDEPENDENT_VALIDATION,'research') is None
    assert successor(Stage.INDEPENDENT_VALIDATION,'synthetic_paper')==Stage.PAPER_ADMISSION


def test_worker_feature_is_off_by_default_and_rejects_legacy(monkeypatch):
    from apps.workflow_service.bootstrap import enabled
    monkeypatch.delenv('WORKFLOW_A_ENABLED',raising=False)
    assert enabled() is False
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1')
    monkeypatch.setenv('XUNTRADE_STACK_PROFILE','legacy')
    with pytest.raises(ValueError,match='unified'):
        enabled()


def test_new_optional_data_request_preserves_original_identities():
    from platforms.factor_hub.domain.mining_contracts import canonical_hash
    value=WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519')
    original=value.model_dump(mode='json',exclude={'data_requirement'})
    assert value.identity()==canonical_hash(original)


@pytest.mark.parametrize('requirement',[{'provider_id':'unknown'}, {'provider_id':'sina_public','min_bars':400,'max_bars':300},
    {'provider_id':'sina_public','allow_paper':True},{'provider_id':'eastmoney_public','start_at':'2026-01-01T00:00:00Z','end_at':'2025-01-01T00:00:00Z'}])
def test_data_requirements_are_bounded_and_cannot_grant_permissions(requirement):
    with pytest.raises(ValidationError):
        WorkflowRequest(instrument_id='EQUITY:CN.SSE:600519',data_requirement=requirement)
