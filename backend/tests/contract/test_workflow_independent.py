import pytest

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.independent import independent_backtest
from platforms.workflow_hub.domain.role_factors import SERIES
from tests.contract.test_workflow_bundles import inputs
from tests.contract.test_workflow_role_factors import inputs as full_rows


def test_independent_whole_bundle_report_does_not_grant_model_feedback_or_component_alpha():
    bundles,_,plan=inputs();rows=full_rows()
    result=independent_backtest(bundles[0],rows,plan)
    report={**result['header'],**result['series']}
    assert canonical_hash(report)==result['report_hash']
    assert report['phase']=='holdout' and set(result['series'])==set(SERIES)
    assert report['measured_bar_count']==plan['segments']['holdout']['stop']-plan['segments']['holdout']['start']+1
    assert not result['feedback_allowed'] and result['llm_feedback'] is None
    assert not result['real_alpha_qualified'] and not result['component_qualification'] and not result['live_qualified']
    assert report['decisions'][0]['source_index']==plan['segments']['holdout']['start']
    with pytest.raises(ValueError,match='FIXED_INPUT'):independent_backtest(bundles[0],rows[:-1],plan)
