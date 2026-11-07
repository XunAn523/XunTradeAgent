import json
import math
import pytest
from pydantic import ValidationError
from platforms.factor_hub.application.synthetic_panel import synthetic_panel
from platforms.factor_hub.domain.panel_research import PanelInput,materialize,cross_sectional_report
from scripts.panel_research import run


def test_future_revisions_do_not_rewrite_earlier_asof_panels():
    request=synthetic_panel();original=materialize(request)
    payload=request.model_dump(mode='json');payload['classifications'][-1]['free_float_market_cap']='999999999999'
    modified=materialize(PanelInput.model_validate(payload))
    assert original['sessions'][:25]==modified['sessions'][:25]
    assert original['sessions'][25]['rows'][0]['market_cap']=='900000000'
    assert modified['sessions'][25]['rows'][0]['market_cap']=='999999999999'
    # A future price correction is excluded from the old view, including history.
    correction=payload['prices'][0].copy();correction['close']='999'
    correction['available_at']=payload['sessions'][30]['decision_at'];payload['prices'].append(correction)
    revised=materialize(PanelInput.model_validate(payload))
    assert modified['sessions'][:30]==revised['sessions'][:30]
    with pytest.raises(ValueError,match='inputs differ'):cross_sectional_report(original,PanelInput.model_validate(payload))


def test_ipo_and_delisting_use_historical_membership_and_missing_prices_stay_visible():
    request=synthetic_panel();panel=materialize(request)
    assert len(panel['sessions'][0]['rows'])==7 and len(panel['sessions'][10]['rows'])==8
    assert len(panel['sessions'][40]['rows'])==7
    payload=request.model_dump(mode='json');missing=payload['prices'][12]['close_at'];instrument=payload['prices'][12]['instrument_id']
    payload['prices'].pop(12);changed=materialize(PanelInput.model_validate(payload))
    row=next(r for s in changed['sessions'] if s['close_at']==missing for r in s['rows'] if r['instrument_id']==instrument)
    assert row['missing_price'] and row['raw_factor'] is None and row['neutral_factor'] is None
    report=cross_sectional_report(panel,request)
    assert len(report['dates'])==60 and report['dates'][-1]['missing_label_count']==7
    assert report['metric_scope']=='CROSS_SECTIONAL' and report['publication_eligible'] is False


def test_neutralization_is_orthogonal_to_industries_and_within_group_logcap():
    panel=materialize(synthetic_panel())
    for session in panel['sessions'][5:]:
        rows=[r for r in session['rows'] if r['neutral_factor'] is not None]
        for industry in {r['industry'] for r in rows}:
            assert abs(math.fsum(r['neutral_factor'] for r in rows if r['industry']==industry))<1e-12
        assert abs(math.fsum(r['neutral_factor']*math.log(float(r['market_cap'])) for r in rows))<1e-10


@pytest.mark.parametrize('kind',['duplicate','binary_float','real','naive'])
def test_panel_rejects_ambiguous_or_unreviewed_input(kind):
    payload=synthetic_panel().model_dump(mode='json')
    if kind=='duplicate':payload['membership'].append(payload['membership'][0])
    elif kind=='binary_float':payload['prices'][0]['close']=1.2
    elif kind=='real':payload['dataset_kind']='REAL'
    else:payload['sessions'][0]['decision_at']='2025-01-02T15:00:05'
    with pytest.raises(ValidationError):PanelInput.model_validate(payload)


def test_cli_artifacts_are_deterministic_and_cannot_overwrite_evidence(tmp_path):
    one=tmp_path/'one';two=tmp_path/'two';request=synthetic_panel()
    assert run(request,one)==run(request,two)
    for path in one.iterdir():assert path.read_bytes()==(two/path.name).read_bytes()
    receipt=json.loads((one/'receipt.json').read_text(encoding='utf-8'))
    assert receipt['state']=='COMMITTED' and not receipt['publication_eligible']
    with pytest.raises(FileExistsError):run(request,one)
