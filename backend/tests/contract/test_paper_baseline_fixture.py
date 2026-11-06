import json
from pathlib import Path

from platforms.trading_hub.domain.execution_contracts import execution_hash
from tests.paper_pipeline_evidence import economic_identity,bars_content_hash,compare_baseline
from copy import deepcopy
import pytest


def test_accepted_baseline_has_fixed_full_inputs_and_exact_financial_rows():
    path=Path(__file__).resolve().parents[1]/'fixtures/paper-normal-baseline-v1.json'
    assert path.stat().st_size<1024*1024
    fixture=json.loads(path.read_text(encoding='utf-8'))
    assert fixture['fixture_schema']=='paper-economic-baseline-v1'
    assert fixture['source']['ci_run']==42187128307
    assert execution_hash(fixture['economic_input'])==fixture['input_hash']=='b83ea96e2204099e3de939c43c0b2798aee00ac9a5ef3cfa13988ffd290b48a1'
    assert execution_hash(fixture['financial_state'])==fixture['financial_hash']=='fb1ca5db0123695679a56c4ebd227a38abf945ea57e20d5dc565d44f4086e44d'
    assert len(fixture['economic_input']['bars'])==304
    assert {bar['instrument_id'] for bar in fixture['economic_input']['bars']}=={'EQUITY:CN.SSE:600518'}
    state=fixture['financial_state']
    assert [len(state[key]) for key in ('orders','fills','cash_ledger','lots','protections')]==[2,3,7,2,0]
    assert state['balances'][0]['available_cash']=='801832.97'


def test_economic_comparison_preserves_semantics_and_links_allocated_factor_identity():
    path=Path(__file__).resolve().parents[1]/'fixtures/paper-normal-baseline-v1.json'
    original=json.loads(path.read_text());changed=deepcopy(original)
    proof=changed['economic_input']['strategy']['runtime_contract']['factor_references']['momentum']
    proof.update(factor_id='new-allocated-factor',run_id='new-run',report_hash='new-verified-report',
        snapshot_hash='new-verified-snapshot',validation_report_id='new-validation')
    changed['economic_input']['strategy']['inputs']['factors']['momentum']['factor_id']='new-allocated-factor'
    expected=compare_baseline(original,original)
    assert compare_baseline(changed,original)==expected
    for field in ('feature_hash','formula_hash','operator_hash','selection_hash','evaluator_version'):
        invalid=deepcopy(changed)
        invalid['economic_input']['strategy']['runtime_contract']['factor_references']['momentum'][field]='different-semantic-identity'
        with pytest.raises((AssertionError,ValueError)):compare_baseline(invalid,original)
    invalid=deepcopy(changed)
    invalid['economic_input']['strategy']['inputs']['factors']['momentum']['factor_id']='unrelated-factor'
    with pytest.raises(ValueError):economic_identity(invalid['economic_input'])
    proof['unrecognized_semantics']='must not be ignored'
    with pytest.raises(ValueError):economic_identity(changed['economic_input'])


def test_materialized_content_compares_exact_numbers_and_all_non_numeric_bar_fields():
    bars=[{'open':'10.00','high':'11','low':'9','close':'10','volume':None,'turnover':'1000','instrument_id':'controlled'}]
    same=deepcopy(bars);same[0]['open']='10.0000000000'
    assert bars_content_hash(same)==bars_content_hash(bars)
    same[0]['open']='10.01'
    assert bars_content_hash(same)!=bars_content_hash(bars)
    same=deepcopy(bars);same[0]['instrument_id']='other'
    assert bars_content_hash(same)!=bars_content_hash(bars)
    same=deepcopy(bars);same[0]['open']=10.0
    with pytest.raises(TypeError):bars_content_hash(same)
