import pytest

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.attribution import describe


def report():
    return {'schema_version':'versioned-backtest-report-v1','engine_version':'cash-equity-backtest-v2',
            'scope':{'scope':'EXPLORATORY','independent_test':False,'interpretation':'EXPLORATORY_REPLAY'},
            'metrics':{'trade_count':2,'total_fees':'10.01'},'equity_curve':[1000,1001],
            'observations':[],'trades':[{'fees':'5.00','reason':'ENTRY'},{'fees':'5.01','reason':'PROTECTION'}],
            'rejected':[{'reason':'PRICE_LIMIT'}],'decisions':[]}


def test_old_exploratory_report_never_grants_optimization_or_llm_feedback():
    value=report();summary=describe(value,canonical_hash(value))
    assert summary==describe(value,canonical_hash(value))
    assert summary['direct_ledger_fees']=='10.01'
    assert summary['rejection_counts']=={'PRICE_LIMIT':1}
    assert not summary['feedback_allowed'] and summary['llm_feedback'] is None
    assert not summary['optimization_plan']['automatic_child_allowed']
    assert summary['cost_counterfactual']=='NOT_RUN'


def test_exposed_holdout_replay_cannot_become_fresh_independent_feedback():
    value=report();value['scope']['interpretation']='REPLAY_OF_ALREADY_EXPOSED_HOLDOUT'
    assert describe(value,canonical_hash(value))['reason']=='REPLAYED_HOLDOUT_NOT_NEW_EVIDENCE'


@pytest.mark.parametrize('change',[lambda r:r.pop('trades'),lambda r:r['metrics'].update(trade_count=3),
    lambda r:r['trades'][0].update(fees='-5'),lambda r:r['trades'][0].update(fees='NaN'),
    lambda r:r['metrics'].update(total_fees='12'),lambda r:r.update(scope='invalid')])
def test_incomplete_or_inconsistent_reports_fail_before_attribution(change):
    value=report();change(value)
    with pytest.raises(ValueError):describe(value,canonical_hash(value))


def test_source_hash_and_legacy_report_version_are_checked():
    value=report()
    with pytest.raises(ValueError,match='HASH'):describe(value,'0'*64)
    value['schema_version']='legacy'
    with pytest.raises(ValueError,match='VERSION'):describe(value,canonical_hash(value))
