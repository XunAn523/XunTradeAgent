"""Finite runtime hypotheses from reconciled observations and one fixed contrast."""
from copy import deepcopy
from decimal import Decimal
import math

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.trading_hub.domain.backtest import replay
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.workflow_hub.domain.bundles import verify
from platforms.workflow_hub.domain.combinations import components
from platforms.workflow_hub.domain.paper_reconciliation import runtime_dates
from platforms.workflow_hub.domain.role_factors import ROLES,SERIES,role_decision

POLICY='runtime-one-role-contrast-v1'
# Three dates authorize a technical hypothesis only. They confer no statistical
# qualification; any successor still needs full research and a new future holdout.
MINIMUM_SESSIONS=3
MAXIMUM_SESSIONS=120


def window_reason(binding,expected,sessions,now):
    if len(expected)<MINIMUM_SESSIONS:return 'RUNTIME_FEEDBACK_MORE_SESSIONS_REQUIRED'
    if not MINIMUM_SESSIONS<=len(sessions)==len(expected)<=MAXIMUM_SESSIONS:return 'RUNTIME_FEEDBACK_SESSIONS_INCOMPLETE'
    expanded=deepcopy(binding)
    expanded['body']['policy']['minimum_runtime_sessions']=len(expected)
    return runtime_dates(expanded,expected,sessions,now)


def contrast_role(bundle,roles):
    """Choose once using previously exposed train/selection evidence only."""
    if bundle['body']['role_result_hash']!=canonical_hash(roles):raise ValueError('RUNTIME_ROLE_SOURCE_CHANGED')
    lookup={item['candidate_hash']:item for item in roles['candidates']}
    choices=[]
    for role in ROLES:
        entries=bundle['body']['combination']['descriptor']['roles'][role]
        values=[float(lookup[item['candidate_hash']]['role_reports'][phase]['metrics']['net_profit'])
            for item in entries for phase in ('train','selection')]
        if not values or any(not math.isfinite(value) for value in values):raise ValueError('RUNTIME_REFERENCE_NONFINITE')
        choices.append((min(values),ROLES.index(role),role,all(value>0 for value in values),len(entries)))
    chosen=min(choices)
    return {'policy':POLICY,'target_role':chosen[2],'reference_paths_positive':chosen[3],'component_count':chosen[4],
        'selection_scope':'EXPOSED_TRAIN_SELECTION_ONLY_NO_INDEPENDENT_METRICS','maximum_replays':2}


def runtime_contrast(bundle,plan,rows,segment,selection):
    body=verify(bundle,plan)
    if (selection['policy']!=POLICY or selection['target_role'] not in ROLES or selection['maximum_replays']!=2
            or not 30<=segment['start']<=segment['stop']<len(rows)
            or not MINIMUM_SESSIONS<=segment['stop']-segment['start']+1<=MAXIMUM_SESSIONS):
        raise ValueError('RUNTIME_CONTRAST_SCOPE_INVALID')
    values=components(body['combination'],body['candidates'],rows)
    result={'version':'workflow-runtime-contrast-v1','policy':POLICY,'bundle_hash':bundle['bundle_hash'],
        'selection':selection,'scope':'RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT','decision_segment':segment,
        'interpretation':'SAME_FLAT_START_COUNTERFACTUAL_NOT_ACTUAL_ACCOUNT_PNL_OR_CAUSAL_PROOF',
        'real_alpha_qualified':False,'live_qualified':False,'trials':[],'series':{}}
    for disabled in (None,selection['target_role']):
        def decision(index,account):
            source_index=segment['start']+index
            return {**role_decision(rows,source_index,account,values,start=segment['start'],stop=segment['stop'],disabled=disabled),
                'source_index':source_index}
        measured=tuple(rows[segment['start']:segment['stop']+1])
        report=replay(measured,None,config=ExecutionConfig.model_validate(body['execution']),
            expected_opens=[row['open_time'] for row in measured],decision=decision)
        label='baseline' if disabled is None else 'without_role'
        result['trials'].append({'label':label,'disabled_role':disabled,'report_hash':canonical_hash(report),
            'header':{key:value for key,value in report.items() if key not in SERIES}})
        for name in SERIES:result['series'][label+':'+name]=report[name]
    return result


def decision(contrast,*,actual_fill_count):
    if (contrast['policy']!=POLICY or contrast['scope']!='RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT'
            or contrast['real_alpha_qualified'] is not False or contrast['live_qualified'] is not False):
        raise ValueError('RUNTIME_CONTRAST_AUTHORITY_INVALID')
    by_label={item['label']:item for item in contrast['trials']}
    if set(by_label)!={'baseline','without_role'}:raise ValueError('RUNTIME_CONTRAST_PAIR_REQUIRED')
    base=by_label['baseline']['header']['metrics'];changed=by_label['without_role']['header']['metrics']
    selector=contrast['selection']
    if by_label['baseline']['disabled_role'] is not None or by_label['without_role']['disabled_role']!=selector['target_role']:
        raise ValueError('RUNTIME_CONTRAST_ROLE_CHANGED')
    delta=float(Decimal(str(changed['net_profit']))-Decimal(str(base['net_profit'])))
    threshold=max(float(base['initial_equity'])*.001,float(base['total_fees'])*2)
    if not math.isfinite(delta) or not math.isfinite(threshold):raise ValueError('RUNTIME_CONTRAST_NONFINITE')
    result={'policy':POLICY,'action':'OBSERVE','target_role':selector['target_role'],'removal_profit_delta':delta,
        'threshold':threshold,'scope':'RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT','real_alpha_qualified':False,
        'interpretation':'TESTABLE_TECHNICAL_HYPOTHESIS_REQUIRES_NEW_RESEARCH_AND_UNSEEN_VALIDATION'}
    if actual_fill_count<2 or base['trade_count']<2:return {**result,'reason':'RUNTIME_TRADE_EVIDENCE_INSUFFICIENT'}
    if delta<=threshold:return {**result,'reason':'RUNTIME_NO_SUPPORTED_CHANGE'}
    if not selector['reference_paths_positive']:return {**result,'action':'FACTOR_SEARCH','reason':'RUNTIME_SCOPED_ROLE_HYPOTHESIS'}
    if selector['component_count']==2:return {**result,'action':'COMBINATION','reason':'RUNTIME_SCOPED_WEIGHT_HYPOTHESIS'}
    return {**result,'reason':'RUNTIME_NO_FINITE_WEIGHT_CHANGE'}
