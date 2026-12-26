"""Whole strategy bundles use frozen research components, never the publication loader."""
import math
from decimal import Decimal

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.trading_hub.domain.backtest import LIQUIDITY_AUDIT, replay
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.trading_hub.domain.roundtrip_metrics import roundtrip_metrics
from platforms.workflow_hub.domain.combinations import components
from platforms.workflow_hub.domain.qualification_policy import CURRENT, GATES, V1, V2, frozen_policy, research_count
from platforms.workflow_hub.domain.robustness import robustness
from platforms.workflow_hub.domain.role_factors import SERIES,role_decision

VERSION=V2


def assemble(combination_set,role_body,design):
    version,policy=frozen_policy(design['plan'])
    if (combination_set['role_result_hash']!=canonical_hash(role_body) or design['scope']!='SYNTHETIC_TECHNICAL'
            or combination_set['plan_hash']!=design['plan_hash'] or combination_set['snapshot_hash']!=design['snapshot_hash']):
        raise ValueError('BUNDLE_DEPENDENCY_IDENTITY_INVALID')
    lookup={item['candidate_hash']:item for item in role_body['candidates']}
    bundles=[]
    for combination in combination_set['combinations']:
        hashes=sorted({entry['candidate_hash'] for entries in combination['descriptor']['roles'].values() for entry in entries})
        candidates=[{key:lookup[checksum][key] for key in ('candidate_hash','role','formula','ir','mapping')} for checksum in hashes]
        body={'version':version,'combination':combination,'candidates':candidates,'execution':design['plan']['execution'],
            'plan_hash':design['plan_hash'],'snapshot_hash':design['snapshot_hash'],'role_result_hash':canonical_hash(role_body),
            'proposal_origin':role_body['proposal_origin'],'qualification_policy':dict(policy),
            'semantics':'EXIT_FIRST_NEXT_OPEN_LONG_ONLY_BOUNDED_PROTECTION_V1','scope':'SYNTHETIC_TECHNICAL',
            'formal_component_qualification':False,'live_qualified':False}
        bundles.append({'bundle_hash':canonical_hash(body),'body':body})
    return bundles


def verify(bundle,plan):
    body=bundle['body']
    version,policy=frozen_policy(plan)
    if (canonical_hash(body)!=bundle['bundle_hash'] or body['version']!=version
            or canonical_hash(body['qualification_policy'])!=canonical_hash(policy)
            or body['plan_hash']!=canonical_hash(plan) or body['execution']!=plan['execution']
            or body['scope']!='SYNTHETIC_TECHNICAL' or body['live_qualified'] is not False):
        raise ValueError('FROZEN_BUNDLE_IDENTITY_INVALID')
    return body


def replay_bundle(bundle,rows,plan,phase,*,disabled=None):
    return _replay(bundle,rows,plan,phase,disabled=disabled,stress=False)


def _replay(bundle,rows,plan,phase,*,disabled,stress):
    body=verify(bundle,plan)
    if phase not in {'train','selection','holdout'}:raise ValueError('UNKNOWN_BUNDLE_PHASE')
    segment=plan['segments'][phase]
    if segment['stop']>=len(rows):raise ValueError('BUNDLE_INPUT_SCOPE_INSUFFICIENT')
    execution=dict(body['execution'])
    if stress:
        if phase!='selection' or disabled or body['version']!=V2:
            raise ValueError('STRESS_SELECTION_ONLY')
        execution['slippage_bps']=str(Decimal(str(execution['slippage_bps']))+CURRENT['extra_slippage_bps'])
    values=components(body['combination'],body['candidates'],rows)
    selected=tuple(rows[segment['start']:segment['stop']+1])
    # Warmup values retain causal history, but flat warmup capital is excluded
    # from the measured segment and its annualized statistics.
    def decision(index,account):
        source_index=segment['start']+index
        return {**role_decision(rows,source_index,account,values,start=segment['start'],stop=segment['stop'],disabled=disabled),
            'source_index':source_index}
    report=replay(selected,None,config=ExecutionConfig.model_validate(execution),audit_liquidity=body['version']==V2,
        expected_opens=[row['open_time'] for row in selected],decision=decision)
    report.update(bundle_version=body['version'],bundle_hash=bundle['bundle_hash'],phase=phase,scope='SYNTHETIC_TECHNICAL',
        decision_segment=segment,measured_bar_count=len(selected),disabled_role=disabled,
        feedback_allowed=phase!='holdout',live_qualified=False)
    if body['version']==V2:
        report['qualification_policy']=dict(body['qualification_policy'])
        report['metrics']['execution_quality']=roundtrip_metrics(report)
        if stress:report['diagnostic_only']=True
    return report


def qualification(report,phase,*,plan=None):
    metrics=report['metrics'];reasons=[]
    version=report['bundle_version']
    if (version not in (V1,V2) or report.get('diagnostic_only')
            or (plan is not None and frozen_policy(plan)[0]!=version)):
        raise ValueError('BUNDLE_QUALIFICATION_POLICY_MISMATCH')
    policy=CURRENT if version==V2 else GATES
    if (version==V2 and canonical_hash(report.get('qualification_policy'))!=canonical_hash(policy)
            or version==V1 and ('qualification_policy' in report or 'execution_quality' in metrics
                                or 'liquidity_audit' in report)):
        raise ValueError('BUNDLE_QUALIFICATION_POLICY_MISMATCH')
    if report['phase']!=phase or report['scope']!='SYNTHETIC_TECHNICAL':raise ValueError('BUNDLE_REPORT_SCOPE_INVALID')
    numeric=('total_return','max_drawdown','net_profit','initial_equity','final_equity','trade_count','total_fees','turnover','sharpe','sortino','annual_return')
    if any(not math.isfinite(float(metrics[key])) for key in numeric if metrics.get(key) is not None):raise ValueError('BUNDLE_METRICS_NONFINITE')
    if (len(report['trades'])!=metrics['trade_count'] or sum((Decimal(t['fees']) for t in report['trades']),Decimal(0))!=Decimal(metrics['total_fees'])):
        raise ValueError('BUNDLE_FEES_OR_TRADE_LEDGER_MISMATCH')
    if report['measured_bar_count']<policy['minimum_'+phase+'_bars']:reasons.append('EFFECTIVE_SAMPLES_INSUFFICIENT')
    if metrics['trade_count']<policy['minimum_trade_count']:reasons.append('TRADES_INSUFFICIENT')
    if metrics['net_profit']<=policy['minimum_net_profit_exclusive']:reasons.append('NET_PROFIT_NOT_POSITIVE')
    if abs(metrics['max_drawdown'])>policy['maximum_drawdown']:reasons.append('DRAWDOWN_LIMIT')
    if version==V2:
        if plan is not None:
            segment=plan['segments'][phase]
            if (report['decision_segment']!=segment or report['measured_bar_count']!=segment['stop']-segment['start']+1
                    or report['execution_config']!=plan['execution'] or report['live_qualified'] is not False
                    or report['disabled_role'] is not None or report['feedback_allowed'] is not (phase!='holdout')):
                raise ValueError('BUNDLE_REPORT_SCOPE_INVALID')
        if report.get('liquidity_audit')!=LIQUIDITY_AUDIT:
            raise ValueError('BUNDLE_LIQUIDITY_LEDGER_MISSING')
        quality=roundtrip_metrics(report)
        if (report['measured_bar_count']!=metrics['sample_count']
                or canonical_hash(quality)!=canonical_hash(metrics.get('execution_quality'))
                or quality['version']!=policy['execution_quality']):
            raise ValueError('BUNDLE_EXECUTION_LEDGER_MISMATCH')
        if quality['max_drawdown']!=metrics['max_drawdown']:
            reasons.append('DRAWDOWN_LEDGER_MISMATCH')
        if quality['completed_roundtrips']<policy['minimum_completed_roundtrips']:
            reasons.append('COMPLETED_ROUNDTRIP_REQUIRED')
        if Decimal(quality['realized_net_profit'])<=Decimal(policy['minimum_realized_net_profit_exclusive']):
            reasons.append('REALIZED_PROFIT_NOT_POSITIVE')
        if Decimal(quality['closed_net_profit'])<=Decimal(policy['minimum_closed_net_profit_exclusive']):
            reasons.append('CLOSED_PROFIT_NOT_POSITIVE')
    return {'passed':not reasons,'reasons':reasons,'policy':policy['version'],'real_alpha_qualified':False}


def verify_selection(bundle,plan,body):
    """A failed candidate used for attribution must never be promoted."""
    verify(bundle,plan)
    identifier=bundle['bundle_hash']
    matches=[t for t in body['trials'] if t['bundle_hash']==identifier]
    if len(matches)!=1 or body['selected_bundle_hash']!=identifier:
        raise ValueError('BUNDLE_NOT_SELECTED')
    for phase in ('train','selection'):
        stored=matches[0][phase]
        report={**stored['header'],**{k:body['series'][identifier+':'+phase+':'+k] for k in SERIES}}
        if (report['bundle_hash']!=identifier or stored['report_hash']!=canonical_hash(report)
                or report['execution_config']!=plan['execution'] or report['disabled_role'] is not None
                or report['decision_segment']!=plan['segments'][phase]
                or qualification(report,phase,plan=plan)!=stored['qualification']
                or stored['qualification']['passed'] is not True):
            raise ValueError('BUNDLE_SELECTION_PROOF_MISMATCH')


def research_backtests(bundles,rows,plan):
    version,_=frozen_policy(plan)
    if not bundles or len(bundles)>plan['limits']['combinations'] or len(rows)!=plan['research_prefix_stop']:
        raise ValueError('BUNDLE_RESEARCH_INPUT_BUDGET')
    output={'version':'workflow-bundle-backtests-v1','scope':'SYNTHETIC_TECHNICAL','trials':[],'series':{}}
    for bundle in bundles:
        trial={'bundle_hash':bundle['bundle_hash']}
        for phase in ('train','selection'):
            report=replay_bundle(bundle,rows,plan,phase)
            trial[phase]={'header':{key:value for key,value in report.items() if key not in SERIES},
                'report_hash':canonical_hash(report),'qualification':qualification(report,phase,plan=plan)}
            for field in SERIES:output['series'][bundle['bundle_hash']+':'+phase+':'+field]=report[field]
        output['trials'].append(trial)
    eligible=[trial for trial in output['trials'] if all(trial[phase]['qualification']['passed'] for phase in ('train','selection'))]
    def rank(trial):
        metrics=trial['selection']['header']['metrics']
        standard=(-metrics['net_profit'],trial['bundle_hash'])
        if version==V1:return standard
        return (-Decimal(metrics['execution_quality']['closed_net_profit']),*standard)
    eligible.sort(key=rank)
    output['selected_bundle_hash']=eligible[0]['bundle_hash'] if eligible else None
    output['feedback_scope']='TRAIN_AND_SELECTION_ONLY'
    if version==V2:
        # Freeze the winner before the single diagnostic replay. A failed
        # candidate can still be explained, never promoted by a stress result.
        lead=eligible[0] if eligible else min(output['trials'],key=lambda t:(
            -t['selection']['header']['metrics']['net_profit'],t['bundle_hash']))
        item=next(b for b in bundles if b['bundle_hash']==lead['bundle_hash'])
        prefix=item['bundle_hash']+':selection:'
        baseline={**lead['selection']['header'],**{k:output['series'][prefix+k] for k in SERIES}}
        stressed=_replay(item,rows,plan,'selection',disabled=None,stress=True)
        segment=plan['segments']['selection']
        closes=[r['close'] for r in rows[segment['start']:segment['stop']+1]]
        output['robustness']=robustness(baseline,stressed,closes)
        output['backtest_count']=research_count(plan,len(bundles))
    return output
