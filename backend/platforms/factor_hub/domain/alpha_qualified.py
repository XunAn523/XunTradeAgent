"""Qualified AlphaMaster adapter: two causal features and four float32 operators.

The upstream global-constant normalization and unqualified feature bank are
deliberately outside this version. Missing observations remain invalid.
"""
import hashlib
import json
import math
from pathlib import Path
import struct
from copy import deepcopy
from platforms.factor_hub.domain.mining_contracts import canonical_hash

ENGINE='alpha_master_rl_qualified_v1'
VERSION='alpha-qualified-evaluator-v1'
FEATURES=('RET','HL_RANGE')
OPS={'ADD':2,'SUB':2,'MUL':2,'NEG':1}
_SOURCE=json.loads(Path(__file__).with_name('alpha_source_manifest.json').read_text(encoding='utf-8'))
_IMPLEMENTATION=hashlib.sha256(Path(__file__).read_bytes().replace(b'\r\n',b'\n')).hexdigest()

def f32(value):
    try:
        value=struct.unpack('f',struct.pack('f',float(value)))[0]
        return value if math.isfinite(value) and abs(value)<=1e20 else None
    except (ValueError,TypeError,OverflowError):return None

def source_manifest():return deepcopy(_SOURCE)

def manifest():
    features={'version':'alpha-adapter-features-v1','features':list(FEATURES),
        'semantics':{'RET':'float32(close[t]/close[t-1]-1); first invalid','HL_RANGE':'float32((high-low)/close)'},
        'missing':'invalid-mask','warmup':2}
    operators={'version':VERSION,'operators':OPS,'numeric':'float32-each-operation; nonfinite-invalid',
        'output_normalization':'none; downstream train-only mapping','upstream_manifest':source_manifest(),
        'implementation_sha256':_IMPLEMENTATION}
    return {'feature_registry':features,'feature_hash':canonical_hash(features),
        'operator_registry':operators,'operator_hash':canonical_hash(operators)}

def features(bars):
    close=[f32(b.get('close')) for b in bars];out={name:[] for name in FEATURES}
    for i,b in enumerate(bars):
        c=close[i];high=f32(b.get('high'));low=f32(b.get('low'))
        previous=close[i-1] if i else None
        ret=f32(f32(c/previous)-1) if c is not None and c>0 and previous is not None and previous>0 else None
        spread=f32(f32(high-low)/c) if c is not None and c>0 and high is not None and low is not None and high>=low else None
        out['RET'].append(ret);out['HL_RANGE'].append(spread)
    return out

def validate(definition):
    m=manifest()
    if (set(definition)!={'engine_id','evaluator_version','kind','tokens','feature_hash','operator_hash'}
        or definition['engine_id']!=ENGINE or definition['evaluator_version']!=VERSION or definition['kind']!='ALPHA_RPN'
        or definition['feature_hash']!=m['feature_hash'] or definition['operator_hash']!=m['operator_hash']):
        raise ValueError('Unknown qualified AlphaMaster definition or implementation')
    tokens=definition['tokens'];depth=0
    if not isinstance(tokens,list) or not 1<=len(tokens)<=16:raise ValueError('Invalid qualified formula length')
    for token in tokens:
        if token in FEATURES:depth+=1
        elif isinstance(token,str) and token in OPS:
            if depth<OPS[token]:raise ValueError('RPN stack underflow')
            depth+=1-OPS[token]
        else:raise ValueError('Unqualified feature/operator')
    if depth!=1:raise ValueError('RPN must leave one result')
    return dict(definition)

def definition(tokens):
    m=manifest()
    return validate({'engine_id':ENGINE,'evaluator_version':VERSION,'kind':'ALPHA_RPN','tokens':list(tokens),
        'feature_hash':m['feature_hash'],'operator_hash':m['operator_hash']})

def evaluate(definition,bars):
    from platforms.factor_hub.domain.formula_evaluator import FormulaResult
    definition=validate(definition)
    if not 1<=len(bars)<=50000:raise ValueError('Qualified series length is outside its budget')
    bank=features(bars);stack=[]
    for token in definition['tokens']:
        if token in FEATURES:stack.append(bank[token]);continue
        arity=OPS[token];operands=stack[-arity:];del stack[-arity:];values=[]
        for args in zip(*operands):
            if any(x is None for x in args):values.append(None);continue
            values.append(f32(-args[0] if token=='NEG' else args[0]+args[1] if token=='ADD' else
                              args[0]-args[1] if token=='SUB' else args[0]*args[1]))
        stack.append(values)
    values=stack[0]
    # A uniform two-bar admission policy also applies to range-only formulas.
    values[0]=None
    mask=tuple(x is not None for x in values)
    return FormulaResult(tuple(values),mask,2,{'WARMUP':1,'MISSING_OR_UNDEFINED':sum(not x for x in mask)-1})
