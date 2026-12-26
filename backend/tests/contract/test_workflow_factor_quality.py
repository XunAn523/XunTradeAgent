"""Offline quality contract for proposal batches, before strategy selection."""

import pytest

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.combinations import build_combinations
from platforms.workflow_hub.domain.role_factors import ROLES, evaluate_proposals
from platforms.workflow_hub.domain.study import study_plan
from tests.contract.test_workflow_role_factors import inputs
from tests.workflow_support import FixtureProposalProvider


@pytest.fixture(scope='module')
def research():
    rows = inputs()
    plan = study_plan(len(rows))
    return rows[:plan['research_prefix_stop']], plan


def eight_proposals():
    batch = FixtureProposalProvider.proposals()
    alternatives = {
        'ENTRY': 'ctx.close(0) / ctx.ema(12) - 1',
        'EXIT': 'ctx.close(0) / ctx.close(3) - 1',
        'TAKE_PROFIT': 'ctx.rsi(7) / 100',
        'STOP_LOSS': 'ctx.atr(5) / ctx.sma(8)',
    }
    batch['proposals'] += [
        {**entry, 'name': entry['role'] + ' alternate', 'formula': alternatives[entry['role']]}
        for entry in batch['proposals']
    ]
    return batch


def test_distinct_signals_survive_and_syntax_failure_is_local_and_replayable(research):
    batch = eight_proposals()
    baseline = evaluate_proposals(batch, *research)
    assert not baseline['rejections']
    assert len(baseline['candidates']) == 8

    batch['proposals'][4].update(formula='ctx.close(', hypothesis='private hypothesis', name='private name')
    result = evaluate_proposals(batch, *research)
    assert result['rejections'] == [{'ordinal': 4, 'role': 'ENTRY', 'reason': 'FACTOR_SYNTAX_INVALID'}]
    assert set(result['covered_roles']) == set(ROLES)
    assert result['candidates'] == [c for c in baseline['candidates'] if c['ordinal'] != 4]
    assert len(result['candidates']) == 7
    assert result == evaluate_proposals(batch, *research)


@pytest.mark.parametrize(('formula', 'reason'), [
    ('ctx.close(-1)', 'FACTOR_FUTURE_REFERENCE'),
    ('ctx.close(0) / 0', 'FACTOR_DIVISION_BY_ZERO'),
    ('42', 'FACTOR_VARIANCE_REQUIRED'),
])
def test_invalid_candidate_does_not_disclose_source_or_complete_a_missing_role(research, formula, reason):
    batch = FixtureProposalProvider.proposals()
    batch['proposals'][0].update(formula=formula, name='private name', hypothesis='private hypothesis')
    result = evaluate_proposals(batch, *research)
    assert result['rejections'] == [{'ordinal': 0, 'role': 'ENTRY', 'reason': reason}]
    assert set(result['covered_roles']) == set(ROLES) - {'ENTRY'}
    assert [candidate['ordinal'] for candidate in result['candidates']] == [1, 2, 3]
    _, plan = research
    with pytest.raises(ValueError, match='FOUR_ROLE_COVERAGE_REQUIRED'):
        build_combinations({**result, 'plan_hash': canonical_hash(plan)}, plan)


def test_formula_and_standardized_signal_duplicates_are_scoped_to_role(research):
    batch = FixtureProposalProvider.proposals()
    entry, exit_ = batch['proposals'][:2]
    source = entry['formula']
    batch['proposals'].extend([
        {**entry, 'formula': f'({source})'},
        {**entry, 'formula': f'({source}) * 2'},
        {**exit_, 'formula': source},
    ])
    result = evaluate_proposals(batch, *research)
    assert result['rejections'] == [
        {'ordinal': 4, 'role': 'ENTRY', 'reason': 'DUPLICATE_ROLE_FORMULA'},
        {'ordinal': 5, 'role': 'ENTRY', 'reason': 'DUPLICATE_ROLE_SIGNAL'},
    ]
    assert set(result['covered_roles']) == set(ROLES)
    assert [candidate['ordinal'] for candidate in result['candidates']] == [0, 1, 2, 3, 6]
    first, last = result['candidates'][0], result['candidates'][-1]
    assert first['ir'] == last['ir']
    assert first['candidate_hash'] != last['candidate_hash']
