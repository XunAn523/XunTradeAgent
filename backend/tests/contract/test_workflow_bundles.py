from copy import deepcopy

import pytest

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.bundles import assemble,research_backtests,replay_bundle,qualification,SERIES
from platforms.workflow_hub.domain.combinations import build_combinations
from platforms.workflow_hub.adapters.bundle_process import compute_backtests
from tests.contract.test_workflow_combinations import body


def inputs():
    roles,rows,plan=body();roles['proposal_origin']='DETERMINISTIC_FIXTURE'
    design={'scope':'SYNTHETIC_TECHNICAL','plan_hash':canonical_hash(plan),'snapshot_hash':roles['snapshot_hash'],'plan':plan}
    combo={'role_result_hash':canonical_hash(roles),'plan_hash':design['plan_hash'],'snapshot_hash':design['snapshot_hash'],
        'combinations':build_combinations(roles,plan)}
    return assemble(combo,roles,design),rows,plan


def test_bundle_backtests_are_segment_scoped_and_ledger_is_recomputable():
    bundles,rows,plan=inputs();result=research_backtests(bundles,rows,plan)
    assert len(result['trials'])==len(bundles)<=8
    for trial in result['trials']:
        for phase in ('train','selection'):
            stored=trial[phase]
            report={**stored['header'],**{field:result['series'][trial['bundle_hash']+':'+phase+':'+field] for field in SERIES}}
            assert canonical_hash(report)==stored['report_hash']
            assert report['metrics']['sample_count']==report['measured_bar_count']
            assert report['measured_bar_count']==plan['segments'][phase]['stop']-plan['segments'][phase]['start']+1
            assert not report['live_qualified']
            # Next-open decisions have strictly earlier close times; trade source
            # indices remain local to this measured segment.
            for trade in report['trades']:
                if trade['signal_index'] is not None:assert trade['signal_index']<trade['index']
    assert result['feedback_scope']=='TRAIN_AND_SELECTION_ONLY'
    assert 'holdout' not in str(result['series'].keys())


@pytest.mark.parametrize('change',['hash','execution','scope','risk','fees','drawdown'])
def test_bundle_or_ledger_tampering_and_drawdown_are_rejected(change):
    bundles,rows,plan=inputs();bundle=deepcopy(bundles[0])
    if change in {'fees','drawdown'}:
        report=replay_bundle(bundle,rows,plan,'selection')
        if change=='fees':
            report['metrics']['total_fees']='999999'
            with pytest.raises(ValueError,match='LEDGER'):qualification(report,'selection')
        else:
            report['metrics']['max_drawdown']=-.21
            assert 'DRAWDOWN_LIMIT' in qualification(report,'selection')['reasons']
        return
    if change=='hash':bundle['bundle_hash']='0'*64
    elif change=='execution':bundle['body']['execution']['commission_rate']='0'
    elif change=='scope':bundle['body']['scope']='REAL'
    else:bundle['body']['combination']['descriptor']['risk']['maximum_exposure']=1
    if change!='hash':bundle['bundle_hash']=canonical_hash(bundle['body'])
    with pytest.raises(ValueError):replay_bundle(bundle,rows,plan,'selection')


@pytest.mark.asyncio
async def test_separate_bundle_process_matches_pure_engine(tmp_path):
    bundles,rows,plan=inputs()
    payload={'bundles':bundles,'rows':rows,'plan':plan}
    assert await compute_backtests('controlled-bundles',payload,tmp_path/'bundle-worker')==research_backtests(bundles,rows,plan)
    with pytest.raises(ValueError):research_backtests(bundles,rows[:-1],plan)
