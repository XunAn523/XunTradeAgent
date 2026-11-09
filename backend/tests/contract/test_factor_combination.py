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
