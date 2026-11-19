"""A distinct, finite combination step. All fitted mappings remain train-only."""
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.role_factors import ROLES,RISK,compile_factor,vector,score

VERSION='workflow-candidate-combination-v1'


def build_combinations(role_body,plan,*,max_count=8):
    if role_body['plan_hash']!=canonical_hash(plan):raise ValueError('COMBINATION_STUDY_IDENTITY_INVALID')
    if set(role_body['covered_roles'])!=set(ROLES):raise ValueError('FOUR_ROLE_COVERAGE_REQUIRED')
    by_role={role:sorted([item for item in role_body['candidates'] if item['role']==role],
        key=lambda item:(-item['role_reports']['selection']['metrics']['net_profit'],item['candidate_hash']))[:2] for role in ROLES}
    output=[];seen=set()
    for policy in ('TOP_ONE','EQUAL_TOP_TWO',*ROLES,'ALTERNATE','WEIGHTED_TOP_TWO'):
        roles={}
        for role,candidates in by_role.items():
            chosen=candidates[:1]
            if policy in {'EQUAL_TOP_TWO','WEIGHTED_TOP_TWO',role}:chosen=candidates
            if policy=='ALTERNATE' and len(candidates)>1:chosen=candidates[1:]
            weights=[1.] if len(chosen)==1 else [.75,.25] if policy=='WEIGHTED_TOP_TWO' else [.5,.5]
            roles[role]=[{'candidate_hash':candidate['candidate_hash'],'ir_hash':canonical_hash(candidate['ir']),
                'mapping':candidate['mapping'],'weight':weight} for candidate,weight in zip(chosen,weights)]
        descriptor={'version':VERSION,'scope':'SYNTHETIC_TECHNICAL','roles':roles,'risk':RISK,
            'combination_policy':'WEIGHTED_TRAINING_ZSCORES_EXIT_FIRST','missing_policy':'REJECT_WHOLE_BUNDLE',
            'maximum_factor_offset':0,'mapping_fit_scope':'TRAIN_ONLY',
            'plan_hash':role_body['plan_hash'],'snapshot_hash':role_body['snapshot_hash']}
        checksum=canonical_hash(descriptor)
        if checksum in seen:continue
        seen.add(checksum)
        output.append({'combination_hash':checksum,'policy':policy,'descriptor':descriptor})
        if len(output)>=min(max_count,8,plan['limits']['combinations']):break
    return output


def components(combination,candidates,rows):
    descriptor=combination['descriptor']
    if canonical_hash(descriptor)!=combination['combination_hash'] or descriptor['version']!=VERSION:
        raise ValueError('COMBINATION_IDENTITY_INVALID')
    if descriptor['risk']!=RISK or set(descriptor['roles'])!=set(ROLES):raise ValueError('COMBINATION_RISK_OR_ROLE_INVALID')
    lookup={candidate['candidate_hash']:candidate for candidate in candidates}
    result={}
    for role,entries in descriptor['roles'].items():
        if (not 1<=len(entries)<=2 or len({item['candidate_hash'] for item in entries})!=len(entries)
                or any(type(item['weight']) not in {int,float} or not 0<item['weight']<=1 for item in entries)
                or abs(sum(item['weight'] for item in entries)-1)>1e-12):raise ValueError('COMBINATION_WEIGHTS_INVALID')
        values=[0.]*len(rows);valid=[True]*len(rows)
        for entry in entries:
            candidate=lookup.get(entry['candidate_hash'])
            if candidate is None or candidate['role']!=role:raise ValueError('COMBINATION_DEPENDENCY_MISSING')
            ir=compile_factor(candidate['formula'])
            if (ir!=candidate['ir'] or canonical_hash(ir)!=entry['ir_hash'] or entry['mapping']!=candidate['mapping']
                    or canonical_hash({'role':role,'ir':ir})!=candidate['candidate_hash']):raise ValueError('COMBINATION_DEPENDENCY_CHANGED')
            series=vector(ir,rows)
            for index,value in enumerate(series):
                if value is None:valid[index]=False
                else:values[index]+=entry['weight']*score(value,entry['mapping'])
        result[role]={'values':[value if available else None for value,available in zip(values,valid)],
            'mapping':{'mean':0.,'scale':1.,'direction':1}}
    return result
