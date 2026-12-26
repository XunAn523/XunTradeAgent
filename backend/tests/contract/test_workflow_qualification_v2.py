"""Offline qualification, proof replay and 6f8923a compatibility checks."""
from contextlib import nullcontext
from copy import deepcopy
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.trading_hub.domain.roundtrip_metrics import roundtrip_metrics
from platforms.workflow_hub.domain.bundles import qualification, research_backtests, verify, verify_selection
from platforms.workflow_hub.domain.independent import independent_backtest, verified_holdout
from platforms.workflow_hub.domain.qualification_policy import CURRENT, V1, V2, frozen_policy, research_count
from platforms.workflow_hub.domain.study import study_plan, future_study_plan
from tests.contract import test_workflow_role_factors as factors
from tests.contract import test_workflow_combinations as combinations
from tests.contract.test_workflow_bundles import inputs
from tests.contract.test_roundtrip_metrics import run


@pytest.fixture(autouse=True)
def fixed_session(monkeypatch):
    closed = factors.closed_bars
    monkeypatch.setattr(factors, 'closed_bars', lambda _: closed(datetime(2026, 12, 25, 10, tzinfo=timezone.utc)))


def test_frozen_v1_matches_pre_upgrade_study_bundle_research_and_holdout(monkeypatch):
    monkeypatch.setattr(combinations, 'study_plan', lambda size: study_plan(size, legacy=True))
    bundles, rows, plan = inputs()
    assert research_count(plan, 8) == 16
    assert canonical_hash(plan) == '128d9358caf04592ffc40e55026c84f83b1cd7a74faf7883c66a89cc65eff48c'
    assert bundles[0]['bundle_hash'] == 'd2b151a5fb52e3fe741ac47cb9d84e2f8944b678f8c303395c5093f15ca7d112'
    result = research_backtests(bundles, rows, plan)
    assert canonical_hash(result) == 'c3e354ee32f4fb65f630b61614629393f2aaef645b9f0195b50c4ea8c521ccc8'
    holdout = independent_backtest(bundles[0], factors.inputs(), plan)
    assert canonical_hash(holdout) == '4580d23e47ef78f876fcaf542c9e89a1b567746171a60c6982f4ef1b88987ddf'
    verify_selection(next(b for b in bundles if b['bundle_hash'] == result['selected_bundle_hash']), plan, result)


@pytest.mark.parametrize('legacy', [False, True])
def test_future_study_versions_cannot_swap_policy(legacy):
    plan = future_study_plan(300, declared_at='2026-12-25T12:00:00Z',
                             known_last_close='2026-12-25T07:00:00Z', legacy=legacy)
    assert frozen_policy(plan)[0] == (V1 if legacy else V2)
    if legacy:
        plan['qualification_policy'] = dict(CURRENT)
    else:
        del plan['qualification_policy']
    with pytest.raises(ValueError, match='FROZEN_QUALIFICATION'):
        frozen_policy(plan)


def test_rehash_cannot_downgrade_frozen_version_or_limits():
    bundles, _, plan = inputs()
    bundle = deepcopy(bundles[0])
    bundle['body']['version'] = V1
    bundle['bundle_hash'] = canonical_hash(bundle['body'])
    with pytest.raises(ValueError, match='FROZEN_BUNDLE'):
        verify(bundle, plan)
    plan['qualification_policy']['minimum_completed_roundtrips'] = 0
    with pytest.raises(ValueError, match='FROZEN_QUALIFICATION'):
        frozen_policy(plan)


def profitable_open():
    report = run([10, 10] + [12]*38, [1, 1] + [None]*38, replay_options={'audit_liquidity': True})
    report.update(phase='selection', scope='SYNTHETIC_TECHNICAL', measured_bar_count=40,
                  qualification_policy=dict(CURRENT), bundle_version=V2)
    report['metrics']['execution_quality'] = roundtrip_metrics(report)
    return report


def test_two_buys_and_positive_marked_profit_are_insufficient():
    report = profitable_open()
    assert report['metrics']['trade_count'] == 2 and report['metrics']['net_profit'] > 0
    eligibility = qualification(report, 'selection')
    assert not eligibility['passed']
    assert set(eligibility['reasons']) == {'COMPLETED_ROUNDTRIP_REQUIRED', 'REALIZED_PROFIT_NOT_POSITIVE',
                                          'CLOSED_PROFIT_NOT_POSITIVE'}


@pytest.mark.parametrize('change', ['liquidity_audit', 'measured_bar_count', 'execution_quality',
                                    'qualification_policy', 'diagnostic_only', 'legacy_tag'])
def test_reject_inconsistent_evidence(change):
    report = profitable_open()
    if change == 'execution_quality':
        report['metrics'][change]['completed_roundtrips'] = 99
    elif change == 'measured_bar_count':
        report[change] += 1
    elif change == 'diagnostic_only':
        report[change] = True
    elif change == 'legacy_tag':
        report['bundle_version'] = V1
        del report['qualification_policy'], report['metrics']['execution_quality']
    else:
        del report[change]
    with pytest.raises(ValueError, match='BUNDLE_'):
        qualification(report, 'selection')


def test_rank_then_diagnose_only_one_selection_and_recheck_proof():
    bundles, rows, plan = inputs()
    result = research_backtests(bundles, rows, plan)
    assert result['backtest_count'] == 2*len(bundles)+1
    assert research_count(plan, 8) + 4 + 1 + 2 == plan['limits']['backtests'] == 24
    with pytest.raises(ValueError):
        research_count(plan, 9)
    selected = result['selected_bundle_hash']
    diagnostic = result['robustness']
    assert diagnostic['phase'] == 'selection' and diagnostic['bundle_hash'] == selected
    assert diagnostic['slippage_bps_delta'] == 5 and diagnostic['scope'] == 'DESCRIPTIVE_ONLY'
    assert diagnostic['rolling_20d']['count'] == 39
    bundle = next(b for b in bundles if b['bundle_hash'] == selected)
    verify_selection(bundle, plan, result)
    trial = next(t for t in result['trials'] if t['bundle_hash'] == selected)
    trial['train']['qualification']['passed'] = False
    with pytest.raises(ValueError, match='SELECTION_PROOF'):
        verify_selection(bundle, plan, result)
    result['selected_bundle_hash'] = None
    with pytest.raises(ValueError, match='NOT_SELECTED'):
        verify_selection(bundle, plan, result)


def test_holdout_recomputes_from_stored_ledger_and_disallows_leakage():
    bundles, _, plan = inputs()
    bundle = bundles[0]
    anchors = dict(plan_hash=canonical_hash(plan), snapshot_hash=bundle['body']['snapshot_hash'])
    design = dict(plan=plan, **anchors)
    stored = independent_backtest(bundle, factors.inputs(), plan) | anchors
    assert verified_holdout(bundle, design, stored)
    corrupt = deepcopy(stored)
    corrupt['header']['metrics']['max_drawdown'] = -0.123456
    corrupt['report_hash'] = canonical_hash({**corrupt['header'], **corrupt['series']})
    for bad in (corrupt, stored | {'feedback_allowed': True}, stored | {'snapshot_hash': 'b'*64},
                stored | {'llm_feedback': {}}, stored | {'series': {}}, stored | {'live_qualified': True}):
        with pytest.raises(ValueError, match='INDEPENDENT_BUNDLE'):
            verified_holdout(bundle, design, bad)


@pytest.mark.asyncio
async def test_existing_v1_design_retry_does_not_adopt_current_policy(monkeypatch):
    from platforms.workflow_hub.application import runtime_successors, study

    plan = study_plan(300, legacy=True)
    snapshot = dict(snapshot_hash='a'*64, snapshot_id='snapshot')
    existing = dict(plan=plan, plan_hash=canonical_hash(plan), scope='SYNTHETIC_TECHNICAL',
                    design_id='design', **snapshot)
    delivery = dict(state='READY', snapshot_id='snapshot', requirement_id='req',
                    delivery=dict(data_origin='OWNED_SYNTHETIC', **snapshot))
    monkeypatch.setattr(study.DataDeliveryService, 'get', AsyncMock(return_value=delivery))
    monkeypatch.setattr(runtime_successors, 'successor_for', AsyncMock(return_value=None))
    connection = SimpleNamespace(transaction=nullcontext, fetchrow=AsyncMock(), execute=AsyncMock())
    pool = SimpleNamespace(acquire=lambda: nullcontext(connection))
    service = study.StudyDesignService(SimpleNamespace(pool=AsyncMock(return_value=pool)),
                                       SimpleNamespace(read_rows=AsyncMock(return_value=(snapshot, [None]*300))))
    monkeypatch.setattr(service, 'get', AsyncMock(return_value=existing))
    result = await service.execute({'run_id': 'run'})
    assert result.disposition == 'ADVANCE'
    assert connection.execute.await_args.args[-1] == existing['plan_hash'] == result.references['plan_hash']


def test_one_combination_crosses_research_attribution_and_sealed_holdout_in_memory():
    from platforms.workflow_hub.domain.bundles import assemble
    from platforms.workflow_hub.domain.refinements import ablate, route
    from tests.workflow_support import FixtureProposalProvider

    plan = study_plan(300)
    rows = factors.inputs()
    prefix = rows[:plan['research_prefix_stop']]
    anchors = dict(plan_hash=canonical_hash(plan), snapshot_hash=canonical_hash(rows))
    design = dict(plan=plan, scope='SYNTHETIC_TECHNICAL', **anchors)
    roles = factors.evaluate_proposals(FixtureProposalProvider.proposals(), prefix, plan)
    roles.update(proposal_origin='DETERMINISTIC_FIXTURE', **anchors)
    combo = dict(role_result_hash=canonical_hash(roles), **anchors,
                 combinations=combinations.build_combinations(roles, plan))
    bundle, = assemble(combo, roles, design)
    backtest = research_backtests([bundle], prefix, plan)
    trial, = backtest['trials']
    attribution = ablate(bundle, prefix, plan, trial['selection']['report_hash'])
    assert route(trial, bundle, roles, attribution)['action'] == 'FREEZE'
    verify_selection(bundle, plan, backtest)
    proof = independent_backtest(bundle, rows, plan) | anchors
    assert verified_holdout(bundle, design, proof)
    assert backtest['backtest_count'] + len(attribution['trials']) + 1 == 8
    assert proof['llm_feedback'] is None and proof['feedback_allowed'] is False
    assert not proof['live_qualified'] and not proof['real_alpha_qualified']
