import json
from pathlib import Path

from platforms.trading_hub.domain.execution_contracts import execution_hash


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
