"""Frozen factor revisions, train-only standardization, predeclared weight grid."""
from copy import deepcopy
import hashlib
import math
from uuid import UUID
from pathlib import Path
from platforms.factor_hub.domain.mining_contracts import canonical_hash

ENGINE='factor_combination_v1'
VERSION='factor-combination-evaluator-v1'
_IMPLEMENTATION=hashlib.sha256(Path(__file__).read_bytes().replace(b'\r\n',b'\n')).hexdigest()

def manifest():
    features={'version':'fixed-factor-revisions-v1','input':'exact factor_id/revision/formula_hash/definition',
        'missing':'invalid-if-any-active-component-missing','nested_combinations':False}
    operators={'version':VERSION,'implementation_sha256':_IMPLEMENTATION,'operator':'weighted-train-zscore',
        'fit':'training-pairs-only','weight_budget':64,'maximum_l1_weight':1,'component_z_clip':10,
        'selection':'validation-only; final holdout via shared durable mining authority'}
    return {'feature_registry':features,'feature_hash':canonical_hash(features),'operator_registry':operators,'operator_hash':canonical_hash(operators)}

def compatible_sources(component,target):
    if (len(component['members'])!=1 or len(target['members'])!=1
            or component['members'][0]['instrument_id']!=target['members'][0]['instrument_id']
            or component['members'][0]['timeframe']!='1d' or target['members'][0]['timeframe']!='1d'):
        raise ValueError('Combination components require the same single daily instrument')
    before,after=component['provenance'],target['provenance']
    if before['data_use']['data_profile_id']!=after['data_use']['data_profile_id'] or any(
            before.get(k)!=after.get(k) for k in ('adjustment','price_currency','price_basis','volume_unit')):
        raise ValueError('Combination component source/profile, price basis and units must match')

def validate(definition):
    from platforms.factor_hub.domain.registry import validate_formula_definition,formula_identity
    m=manifest()
    if (set(definition)!={'engine_id','evaluator_version','kind','components','weights','feature_hash','operator_hash'}
        or definition['engine_id']!=ENGINE or definition['evaluator_version']!=VERSION or definition['kind']!='FACTOR_COMBINATION'
        or definition['feature_hash']!=m['feature_hash'] or definition['operator_hash']!=m['operator_hash']):
        raise ValueError('Unknown factor combination identity')
    components=definition['components'];weights=definition['weights']
    if not isinstance(components,list) or not 2<=len(components)<=8 or len(weights)!=len(components):raise ValueError('A combination requires 2 to 8 frozen components')
    if any(type(w) not in (float,int) or not math.isfinite(w) for w in weights) or not 0<math.fsum(abs(w) for w in weights)<=1+1e-12:
        raise ValueError('Combination weights require finite nonzero L1 norm <= 1')
    seen=set()
    for item in components:
        if set(item)!={'factor_id','revision','formula_hash','definition','mapping'} or item['definition'].get('engine_id')==ENGINE:
            raise ValueError('Invalid or nested combination component')
        key=(item['factor_id'],item['revision'])
        if str(UUID(item['factor_id']))!=item['factor_id'] or type(item['revision']) is not int or item['revision']<1:
            raise ValueError('Combination component requires a canonical fixed revision')
        if key in seen:raise ValueError('Repeated factor revision')
        seen.add(key);validate_formula_definition(item['definition'])
        if formula_identity(item['definition'])!=item['formula_hash']:raise ValueError('Component formula changed')
        mapping=item['mapping']
        if (mapping.get('status')!='FROZEN' or mapping.get('version')!='train-zscore-tanh-v1'
                or mapping.get('direction') not in (-1,1) or not math.isfinite(mapping.get('mean',float('nan')))
                or not math.isfinite(mapping.get('deviation',float('nan'))) or mapping['deviation']<=0):
            raise ValueError('Component normalization requires a frozen training fit')
    return deepcopy(definition)

def definition(components,weights):
    m=manifest()
    return validate({'engine_id':ENGINE,'evaluator_version':VERSION,'kind':'FACTOR_COMBINATION','components':components,
        'weights':list(weights),'feature_hash':m['feature_hash'],'operator_hash':m['operator_hash']})

def evaluate(definition,bars):
    from platforms.factor_hub.domain.registered_evaluation import evaluate_formula
    from platforms.factor_hub.domain.formula_evaluator import FormulaResult
    definition=validate(definition);components=definition['components'];weights=definition['weights']
    evaluated=[evaluate_formula(item['definition'],bars) for item in components];values=[]
    for i in range(len(bars)):
        row=[]
        for item,series,weight in zip(components,evaluated,weights):
            if not weight:continue
            value=series.values[i]
            if value is None:row=None;break
            m=item['mapping'];z=m['direction']*(value-m['mean'])/m['deviation']
            row.append(weight*max(-10,min(10,z)))
        value=math.fsum(row) if row is not None else None
        values.append(value if value is None or math.isfinite(value) else None)
    warmup=max(item.warmup for item,w in zip(evaluated,weights) if w);mask=tuple(v is not None for v in values)
    return FormulaResult(tuple(values),mask,warmup,{'WARMUP':min(warmup-1,len(bars)),
        'MISSING_OR_UNDEFINED':max(0,sum(not v for v in mask)-min(warmup-1,len(bars)))})

def search(request,bars,*,progress=None,started=None,previous_attempts=0,context=None,**_):
    from platforms.factor_hub.domain.registered_evaluation import evaluate_formula
    from platforms.factor_hub.domain.evaluation import fit_mapping
    # The orchestrator supplies these exact verified references plus only the
    # train/validation capability; this routine never receives holdout labels.
    payload=context
    if payload is None:raise PermissionError('Combination search requires its bounded selection capability')
    references=payload['reference_manifest'];wanted=[(str(x.factor_id),x.revision) for x in request.combination.factors]
    lookup={(r['factor_id'],r['revision']):r for r in references}
    labels=[None]*len(bars);indices=[]
    for sample in payload['split']['train']['samples']:labels[sample['index']]=sample['label'];indices.append(sample['index'])
    components=[]
    for key in wanted:
        if key not in lookup:raise ValueError('Requested fixed factor revision is not in the frozen reference set')
        r=lookup[key]
        if r['definition']['engine_id']==ENGINE:raise ValueError('Nested combinations are not supported')
        values=evaluate_formula(r['definition'],bars)
        if request.split.warmup<values.warmup:raise ValueError('Combination warmup is shorter than a component requirement')
        mapping=fit_mapping(list(values.values),indices,labels,maximum_exposure=1)
        if mapping['status']!='FROZEN':raise ValueError('Component cannot be fitted on training data')
        components.append({**{k:r[k] for k in ('factor_id','revision','formula_hash','definition')},'mapping':mapping})
    attempts=[];seen={}
    for weights in request.combination.weight_grid:
        if previous_attempts+len(attempts)>=request.budget.max_attempts:
            return {'state':'BUDGET_EXHAUSTED','reason':'COMBINATION_TRIAL_BUDGET','attempt_count':len(attempts),
                'configured_attempts':len(request.combination.weight_grid),'attempts':attempts}
        item={'sequence':previous_attempts+len(attempts)+1,'kind':'FACTOR_COMBINATION','parameters':{'weights':list(weights)},'validation_state':'NOT_RUN'}
        if started:started(dict(item))
        d=definition(components,weights);identity=canonical_hash(d)
        item.update(definition=d,formula_hash=identity,formula='weighted fixed factor revisions')
        from platforms.factor_hub.domain.formula_evaluator import formula_node_count
        nodes=1+sum(len(x['definition']['tokens']) if x['definition']['engine_id']=='alpha_master_rl_qualified_v1'
                    else formula_node_count(x['definition']['kind']) for x in components)
        if nodes>request.budget.max_nodes:item.update(state='INVALID',reason='FORMULA_NODE_BUDGET_EXCEEDED')
        elif identity in seen:item.update(state='STRUCTURAL_DUPLICATE',duplicate_of=seen[identity])
        else:
            seen[identity]=item['sequence'];out=evaluate(d,bars)
            item.update(state='CANDIDATE',values=list(out.values),valid_mask=list(out.valid_mask),warmup=out.warmup,numeric_reasons=out.reasons)
        attempts.append(item)
        if progress:progress(item)
    return {'state':'SUCCEEDED','reason':None,'attempt_count':len(attempts),'configured_attempts':len(request.combination.weight_grid),
        'attempts':attempts,'combination_scope':'SINGLE_INSTRUMENT_FIXED_FACTORS; TRAIN_FIT_VALIDATION_SELECTION'}
