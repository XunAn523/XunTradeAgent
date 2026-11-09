from copy import deepcopy
import pytest
from platforms.factor_hub.domain import factor_combination as c
from platforms.factor_hub.domain.registry import make_formula,formula_identity

def components():
    out=[]
    for i in (2,3):
        d=make_formula('MOMENTUM',{'window':i})
        out.append({'factor_id':f'00000000-0000-0000-0000-{i:012d}','revision':1,'formula_hash':formula_identity(d),
            'definition':d,'mapping':{'status':'FROZEN','version':'train-zscore-tanh-v1','direction':1,'mean':.01,'deviation':.02}})
    return out

def test_fixed_revision_combination_is_prefix_causal_and_missing_is_not_zero():
    rows=[{'close':str(10+i/10)} for i in range(30)];d=c.definition(components(),(.5,.5));full=c.evaluate(d,rows)
    for cut in range(4,30):assert c.evaluate(d,rows[:cut]).values==full.values[:cut]
    rows[12]['close']=None;missing=c.evaluate(d,rows)
    assert missing.values[12] is None and missing.values[:12]==full.values[:12]
    assert full.warmup==4

@pytest.mark.parametrize('change',['revision','formula','mapping','weights','duplicate','nested'])
def test_invalid_or_changed_combination_is_rejected(change):
    d=c.definition(components(),(.5,.5))
    if change=='revision':d['components'][0]['formula_hash']='0'*64
    elif change=='formula':d['components'][0]['definition']['parameters']['window']=4
    elif change=='mapping':d['components'][0]['mapping']['deviation']=0
    elif change=='weights':d['weights']=[1,1]
    elif change=='duplicate':d['components'][1]=deepcopy(d['components'][0])
    else:d['components'][0]['definition']['engine_id']=c.ENGINE
    with pytest.raises(ValueError):c.validate(d)

def test_validation_labels_and_future_prices_cannot_change_training_fit_or_fixed_weights():
    import math
    from types import SimpleNamespace as N
    refs=[{k:v for k,v in x.items() if k!='mapping'} for x in components()]
    config=N(combination=N(factors=[N(factor_id=r['factor_id'],revision=r['revision']) for r in refs],weight_grid=[(.5,.5),(.75,.25)]),
        split=N(warmup=4),budget=N(max_nodes=32,max_attempts=2))
    rows=[{'close':str(10+i/10+math.sin(i)/5)} for i in range(40)]
    context={'reference_manifest':refs,'split':{'train':{'samples':[{'index':i,'label':math.sin(i)} for i in range(4,20)]},
        'validation':{'samples':[{'index':i,'label':math.cos(i)} for i in range(20,30)]}}}
    first=c.search(config,tuple(rows),context=context)
    changed=deepcopy(context)
    for r in changed['split']['validation']['samples']:r['label']=-1000*r['label']
    changed_rows=deepcopy(rows)
    for r in changed_rows[30:]:r['close']=str(float(r['close'])*10)
    again=c.search(config,tuple(changed_rows),context=changed)
    assert [t['definition'] for t in first['attempts']]==[t['definition'] for t in again['attempts']]
    assert first['attempts'][0]['values'][:30]==again['attempts'][0]['values'][:30]

@pytest.mark.parametrize('key',['data_profile_id','adjustment','price_currency','price_basis','volume_unit'])
def test_combination_cannot_bypass_component_source_and_unit_contracts(key):
    source={'members':[{'instrument_id':'EQUITY:CN.SSE:600519','timeframe':'1d'}],
        'provenance':{'data_use':{'data_profile_id':'controlled'},'adjustment':'NONE','price_currency':'CNY','price_basis':'LAST','volume_unit':'SHARE'}}
    target=deepcopy(source);c.compatible_sources(source,target)
    if key=='data_profile_id':target['provenance']['data_use'][key]='different'
    else:target['provenance'][key]='different'
    with pytest.raises(ValueError):c.compatible_sources(source,target)
