"""Whole strategy bundles use frozen research components, never the publication loader."""
import math
from decimal import Decimal

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.trading_hub.domain.backtest import replay
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.workflow_hub.domain.combinations import components
from platforms.workflow_hub.domain.role_factors import SERIES,role_decision

VERSION='workflow-strategy-bundle-v1'
GATES={'version':'synthetic-bundle-technical-gates-v1','minimum_train_bars':120,'minimum_selection_bars':40,
       'minimum_holdout_bars':40,'minimum_trade_count':2,'minimum_net_profit_exclusive':0.,'maximum_drawdown':.20,
       'scope':'SYNTHETIC_TECHNICAL_ONLY','real_alpha_qualified':False}


def assemble(combination_set,role_body,design):
    if (combination_set['role_result_hash']!=canonical_hash(role_body) or design['scope']!='SYNTHETIC_TECHNICAL'
            or combination_set['plan_hash']!=design['plan_hash'] or combination_set['snapshot_hash']!=design['snapshot_hash']):
        raise ValueError('BUNDLE_DEPENDENCY_IDENTITY_INVALID')
    lookup={item['candidate_hash']:item for item in role_body['candidates']}
    bundles=[]
    for combination in combination_set['combinations']:
        hashes=sorted({entry['candidate_hash'] for entries in combination['descriptor']['roles'].values() for entry in entries})
        candidates=[{key:lookup[checksum][key] for key in ('candidate_hash','role','formula','ir','mapping')} for checksum in hashes]
        body={'version':VERSION,'combination':combination,'candidates':candidates,'execution':design['plan']['execution'],
            'plan_hash':design['plan_hash'],'snapshot_hash':design['snapshot_hash'],'role_result_hash':canonical_hash(role_body),
            'proposal_origin':role_body['proposal_origin'],'qualification_policy':GATES,
            'semantics':'EXIT_FIRST_NEXT_OPEN_LONG_ONLY_BOUNDED_PROTECTION_V1','scope':'SYNTHETIC_TECHNICAL',
            'formal_component_qualification':False,'live_qualified':False}
        bundles.append({'bundle_hash':canonical_hash(body),'body':body})
    return bundles


def verify(bundle,plan):
    body=bundle['body']
    if (canonical_hash(body)!=bundle['bundle_hash'] or body['version']!=VERSION or body['qualification_policy']!=GATES
            or body['plan_hash']!=canonical_hash(plan) or body['execution']!=plan['execution']
            or body['scope']!='SYNTHETIC_TECHNICAL' or body['live_qualified'] is not False):
        raise ValueError('FROZEN_BUNDLE_IDENTITY_INVALID')
    return body


def replay_bundle(bundle,rows,plan,phase,*,disabled=None):
    body=verify(bundle,plan)
    if phase not in {'train','selection','holdout'}:raise ValueError('UNKNOWN_BUNDLE_PHASE')
    segment=plan['segments'][phase]
    if segment['stop']>=len(rows):raise ValueError('BUNDLE_INPUT_SCOPE_INSUFFICIENT')
    values=components(body['combination'],body['candidates'],rows)
    selected=tuple(rows[segment['start']:segment['stop']+1])
    # Warmup values retain causal history, but flat warmup capital is excluded
    # from the measured segment and its annualized statistics.
    def decision(index,account):
        source_index=segment['start']+index
        return {**role_decision(rows,source_index,account,values,start=segment['start'],stop=segment['stop'],disabled=disabled),
            'source_index':source_index}
    report=replay(selected,None,config=ExecutionConfig.model_validate(body['execution']),
        expected_opens=[row['open_time'] for row in selected],decision=decision)
    report.update(bundle_version=VERSION,bundle_hash=bundle['bundle_hash'],phase=phase,scope='SYNTHETIC_TECHNICAL',
        decision_segment=segment,measured_bar_count=len(selected),disabled_role=disabled,
        feedback_allowed=phase!='holdout',live_qualified=False)
    return report


def qualification(report,phase):
    metrics=report['metrics'];reasons=[]
    if report['phase']!=phase or report['scope']!='SYNTHETIC_TECHNICAL':raise ValueError('BUNDLE_REPORT_SCOPE_INVALID')
    numeric=('total_return','max_drawdown','net_profit','initial_equity','final_equity','trade_count','total_fees','turnover','sharpe','sortino','annual_return')
    if any(not math.isfinite(float(metrics[key])) for key in numeric if metrics.get(key) is not None):raise ValueError('BUNDLE_METRICS_NONFINITE')
    if (len(report['trades'])!=metrics['trade_count'] or sum((Decimal(t['fees']) for t in report['trades']),Decimal(0))!=Decimal(metrics['total_fees'])):
        raise ValueError('BUNDLE_FEES_OR_TRADE_LEDGER_MISMATCH')
    if report['measured_bar_count']<GATES['minimum_'+phase+'_bars']:reasons.append('EFFECTIVE_SAMPLES_INSUFFICIENT')
    if metrics['trade_count']<GATES['minimum_trade_count']:reasons.append('TRADES_INSUFFICIENT')
    if metrics['net_profit']<=GATES['minimum_net_profit_exclusive']:reasons.append('NET_PROFIT_NOT_POSITIVE')
    if abs(metrics['max_drawdown'])>GATES['maximum_drawdown']:reasons.append('DRAWDOWN_LIMIT')
    return {'passed':not reasons,'reasons':reasons,'policy':GATES['version'],'real_alpha_qualified':False}


def research_backtests(bundles,rows,plan):
    if not bundles or len(bundles)>plan['limits']['combinations'] or len(rows)!=plan['research_prefix_stop']:
        raise ValueError('BUNDLE_RESEARCH_INPUT_BUDGET')
    output={'version':'workflow-bundle-backtests-v1','scope':'SYNTHETIC_TECHNICAL','trials':[],'series':{}}
    for bundle in bundles:
        trial={'bundle_hash':bundle['bundle_hash']}
        for phase in ('train','selection'):
            report=replay_bundle(bundle,rows,plan,phase)
            trial[phase]={'header':{key:value for key,value in report.items() if key not in SERIES},
                'report_hash':canonical_hash(report),'qualification':qualification(report,phase)}
            for field in SERIES:output['series'][bundle['bundle_hash']+':'+phase+':'+field]=report[field]
        output['trials'].append(trial)
    eligible=[trial for trial in output['trials'] if all(trial[phase]['qualification']['passed'] for phase in ('train','selection'))]
    eligible.sort(key=lambda trial:(-trial['selection']['header']['metrics']['net_profit'],trial['bundle_hash']))
    output['selected_bundle_hash']=eligible[0]['bundle_hash'] if eligible else None
    output['feedback_scope']='TRAIN_AND_SELECTION_ONLY'
    return output
