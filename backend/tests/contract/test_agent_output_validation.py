"""Semantic model faults against a real canonical replay and local engine."""
from copy import deepcopy

import pytest

from platforms.agent_trading_hub.adapters.pa_agent.deterministic_engine import DeterministicPAEngine
from platforms.agent_trading_hub.application.analysis_validation import validate_decision, validate_diagnosis
from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway, AnalysisInputRequest
from platforms.agent_trading_hub.ports.analysis_engine import IncrementalAnalysisContext
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.shared.kernel.errors import AgentTradeSignalInvalidError


@pytest.fixture
async def canonical_outputs():
    snapshot = await AnalysisInputGateway(None).resolve(AnalysisInputRequest(
        'parquet_replay', 'EQUITY:CN.SSE:600519', CanonicalTimeframe.D1, 80))
    engine = DeterministicPAEngine(); context = IncrementalAnalysisContext()
    diagnosis = (await engine.diagnose(snapshot, 'controlled semantic acceptance', context)).payload
    decision = (await engine.decide(snapshot, 'controlled semantic acceptance', diagnosis, context)).payload
    assert decision['trade_action'] == 'ENTER_LONG'
    return snapshot, diagnosis, decision


@pytest.mark.parametrize('value', ['NaN', 'Infinity', '-Infinity', 'invalid', False, '', 0, -1])
async def test_non_null_invalid_stop_cannot_become_an_unprotected_decision(canonical_outputs, value):
    snapshot, diagnosis, original = canonical_outputs
    decision = {**original, 'stop_loss_price': value,
        'protection_mode': 'PRICE' if type(value) in (int, float) else 'NO_STOP', 'take_profits': []}
    with pytest.raises(AgentTradeSignalInvalidError): validate_decision(snapshot, diagnosis, decision)


@pytest.mark.parametrize('field,value', [('entry_price', 'NaN'), ('entry_price', -1), ('entry_price', 0),
    ('take_profits', ['Infinity']), ('take_profits', [0]), ('take_profits', [-1]),
    ('protection_mode', 'NO_STOP')])
async def test_bad_execution_prices_and_protection_are_rejected(canonical_outputs, field, value):
    snapshot, diagnosis, original = canonical_outputs
    decision = {**original, field: value}
    if field == 'entry_price' and value == 'NaN':
        decision.update(trade_action='NO_TRADE', entry_price=value, stop_loss_price=None, protection_mode='NO_STOP', take_profits=[])
    with pytest.raises(AgentTradeSignalInvalidError): validate_decision(snapshot, diagnosis, decision)


@pytest.mark.parametrize('stage', ['stage1', 'stage2'])
@pytest.mark.parametrize('field,value', [('node_id', None), ('question', ''), ('answer', False), ('reason', None),
    ('bar_range', 'K81-K1'), ('bar_range', 'K0'), ('bar_range', 'future-bar')])
async def test_both_stages_require_meaningful_nodes_and_closed_bar_references(canonical_outputs, stage, field, value):
    snapshot, diagnosis, decision = canonical_outputs
    payload = deepcopy(diagnosis if stage == 'stage1' else decision)
    payload['evidence' if stage == 'stage1' else 'decision_trace'][0][field] = value
    with pytest.raises(AgentTradeSignalInvalidError):
        if stage == 'stage1': validate_diagnosis(snapshot, payload)
        else: validate_decision(snapshot, diagnosis, payload)


async def test_explicit_null_stop_remains_supported_and_false_confidence_is_rejected(canonical_outputs):
    snapshot, diagnosis, decision = canonical_outputs
    valid = {**decision, 'stop_loss_price': None, 'protection_mode': 'NO_STOP', 'take_profits': []}
    assert validate_decision(snapshot, diagnosis, valid)['validation']['status'] == 'passed'
    for value in (False, float('inf')):
        with pytest.raises(AgentTradeSignalInvalidError): validate_decision(snapshot, diagnosis, {**valid, 'confidence': value})
