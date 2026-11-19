"""Finite, deterministic research routing from scoped simulation contrasts."""
from copy import deepcopy
import math

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.bundles import replay_bundle,SERIES
from platforms.workflow_hub.domain.role_factors import ROLES

POLICY='workflow-refinement-routing-v1'


def ablate(bundle,rows,plan,reference_report_hash):
    if len(rows)!=plan['research_prefix_stop']:raise ValueError('ABLATION_RESEARCH_PREFIX_REQUIRED')
    body={'version':'workflow-role-ablation-v1','scope':'TRAIN_AND_SELECTION_ONLY','phase':'selection',
        'bundle_hash':bundle['bundle_hash'],'reference_report_hash':reference_report_hash,
        'intervention':'REMOVE_ONE_LEARNED_ROLE_RETAIN_HARD_RISK','trials':[],'series':{}}
    for role in ROLES:
        report=replay_bundle(bundle,rows,plan,'selection',disabled=role)
        body['trials'].append({'role':role,'report_hash':canonical_hash(report),'header':{key:value for key,value in report.items() if key not in SERIES}})
        for field in SERIES:body['series'][role+':'+field]=report[field]
    return body


def route(trial,bundle,role_body,contrast):
    if (contrast['scope']!='TRAIN_AND_SELECTION_ONLY' or contrast['phase']!='selection'
            or contrast['bundle_hash']!=bundle['bundle_hash'] or contrast['reference_report_hash']!=trial['selection']['report_hash']
            or bundle['body']['role_result_hash']!=canonical_hash(role_body)):
        raise ValueError('REFINEMENT_RESEARCH_AUTHORITY_REQUIRED')
    if {item['role'] for item in contrast['trials']}!=set(ROLES):
        return {'action':'OBSERVE','reason':'CONTRAST_EVIDENCE_INSUFFICIENT','policy':POLICY}
    base=trial['selection']['header']['metrics']
    threshold=max(base['initial_equity']*.001,float(base['total_fees'])*2)
    effects=[];lookup={candidate['candidate_hash']:candidate for candidate in role_body['candidates']}
    for item in contrast['trials']:
        report=item['header']
        if report['phase']!='selection' or report['bundle_hash']!=bundle['bundle_hash'] or report['disabled_role']!=item['role']:
            raise ValueError('REFINEMENT_CONTRAST_IDENTITY_INVALID')
        if report['measured_bar_count']<40:return {'action':'OBSERVE','reason':'CONTRAST_EVIDENCE_INSUFFICIENT','policy':POLICY}
        entries=bundle['body']['combination']['descriptor']['roles'][item['role']]
        stable=all(all(lookup[entry['candidate_hash']]['role_reports'][phase]['metrics']['net_profit']>0 for phase in ('train','selection')) for entry in entries)
        effects.append({'role':item['role'],'removal_profit_delta':report['metrics']['net_profit']-base['net_profit'],
            'reference_paths_positive':stable,'component_count':len(entries)})
    if not math.isfinite(threshold) or any(not math.isfinite(item['removal_profit_delta']) for item in effects):
        raise ValueError('REFINEMENT_EVIDENCE_NONFINITE')
    harmful=sorted([effect for effect in effects if effect['removal_profit_delta']>threshold],
        key=lambda effect:(-effect['removal_profit_delta'],ROLES.index(effect['role'])))
    weak=next((effect for effect in harmful if not effect['reference_paths_positive']),None)
    reweight=next((effect for effect in harmful if effect['reference_paths_positive'] and effect['component_count']==2),None)
    passed=all(trial[phase]['qualification']['passed'] for phase in ('train','selection'))
    decision={'policy':POLICY,'effects':effects,'threshold':threshold,'feedback_scope':'TRAIN_AND_SELECTION_ONLY',
        'effect_interpretation':'SIMULATED_COMPONENT_REMOVAL_DIFFERENCE','real_alpha_qualified':False}
    if weak:return {**decision,'action':'FACTOR_SEARCH','target_role':weak['role'],'reason':'WEAK_ROLE_REFERENCE_AND_REMOVAL_CONTRAST'}
    if reweight:return {**decision,'action':'COMBINATION','target_role':reweight['role'],'reason':'STABLE_ROLE_REFERENCES_COMPOSITION_CONTRAST'}
    return {**decision,'action':'FREEZE' if passed else 'NO_QUALIFIED_CANDIDATE',
        'reason':'QUALIFIED_BUNDLE_SEARCH_STOPPED' if passed else 'NO_SUPPORTED_REFINEMENT'}


def reweight_combination(parent,role):
    result=deepcopy(parent);entries=result['descriptor']['roles'][role]
    if len(entries)!=2:raise ValueError('REWEIGHT_REQUIRES_TWO_FIXED_COMPONENTS')
    entries[0]['weight'],entries[1]['weight']=(.25,.75) if entries[0]['weight']>=.5 else (.75,.25)
    result['combination_hash']=canonical_hash(result['descriptor'])
    result['policy']='ATTRIBUTION_REWEIGHT_'+role
    if result['combination_hash']==parent['combination_hash']:raise ValueError('REFINEMENT_MUST_CHANGE_A_PARAMETER')
    return result
