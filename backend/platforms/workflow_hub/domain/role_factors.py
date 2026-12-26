"""Versioned technical candidates. Generated text is compiled to a numeric whitelist."""
import ast
import math
from statistics import fmean,pstdev

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.strategy_hub.domain.expressions import compile_expression
from platforms.strategy_hub.domain.evaluator import ReadOnlyContext,interpret,EvaluationUnavailable,finite
from platforms.trading_hub.domain.backtest import replay
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.workflow_hub.domain.model_proposals import ProposalBatch

VERSION='workflow-role-factor-v1'
ROLES=('ENTRY','EXIT','TAKE_PROFIT','STOP_LOSS')
SERIES=('equity_curve','trades','observations','rejected','decisions')
RISK={'maximum_exposure':.25,'minimum_stop_fraction':.005,'maximum_stop_fraction':.05,
      'minimum_profit_fraction':.01,'maximum_profit_fraction':.10}


def compile_factor(formula):
    if not isinstance(formula,str) or len(formula)>2000:raise ValueError('FACTOR_SOURCE_BUDGET')
    try:
        source=ast.parse(formula,mode='eval')
    except (SyntaxError, UnicodeError) as exc:
        raise ValueError('FACTOR_SYNTAX_INVALID') from exc
    for node in ast.walk(source):
        if isinstance(node,ast.Lambda):
            raise ValueError('FACTOR_LAMBDA_FORBIDDEN')
        if (isinstance(node,ast.Call) and isinstance(node.func,ast.Attribute)
                and node.func.attr in {'open','high','low','close','volume'} and node.args
                and isinstance(node.args[0],ast.UnaryOp) and isinstance(node.args[0].op,ast.USub)):
            raise ValueError('FACTOR_FUTURE_REFERENCE')
    try:
        ir=compile_expression(formula,expected='number')
    except ValueError as exc:
        raise ValueError('FACTOR_EXPRESSION_INVALID') from exc
    pending=[ir]
    while pending:
        node=pending.pop()
        if node['op']=='context':
            name,args=node['name'],node['args']
            if name in {'open','high','low','close','volume'}:
                if args and not 0<=args[0]<=30:raise ValueError('FACTOR_LOOKBACK_BUDGET')
            elif name in {'sma','ema','atr','rsi'}:
                if not 2<=args[0]<=30:raise ValueError('FACTOR_LOOKBACK_BUDGET')
            else:raise ValueError('FACTOR_CONTEXT_FORBIDDEN')
        else:
            if node['op'] not in {'constant','neg','pos','add','sub','mul','div','mod','pow'}:
                raise ValueError('FACTOR_OPERATOR_FORBIDDEN')
            pending.extend(node.get('args',[]))
    return {'version':VERSION,'expression':ir}


def vector(ir,rows):
    if ir.get('version')!=VERSION or not 1<=len(rows)<=10000:raise ValueError('FACTOR_INPUT_BUDGET')
    context=ReadOnlyContext(tuple(rows),0,budget=1000000)
    values=[]
    for index in range(len(rows)):
        try:values.append(finite(interpret(ir['expression'],context,index)))
        except EvaluationUnavailable as error:
            if error.code!='WARMUP_REQUIRED':raise
            values.append(None)
    return values


def mapping(values,segment):
    sample=values[segment['start']:segment['stop']]
    if any(value is None for value in sample) or len(sample)<120:raise ValueError('FACTOR_COVERAGE_REQUIRED')
    mean,scale=fmean(sample),pstdev(sample)
    if not math.isfinite(scale) or scale<=1e-10:raise ValueError('FACTOR_VARIANCE_REQUIRED')
    return {'version':'training-zscore-v1','mean':mean,'scale':scale,'direction':1,
            'fit_start':segment['start'],'fit_stop':segment['stop']}


def score(value,fit):
    if value is None:raise ValueError('FACTOR_VALUE_MISSING')
    return max(-3.,min(3.,finite((value-fit['mean'])/fit['scale'])*fit['direction']))


def role_decision(rows,index,account,components,*,start=30,stop=None,disabled=None):
    """Common real-position semantics used by role tests and whole bundles."""
    if index<start or (stop is not None and index>=stop):return {'state':'UNAVAILABLE','reason':'OUTSIDE_DECISION_SEGMENT'}
    close=finite(rows[index]['close'])
    momentum=close/fmean(finite(row['close']) for row in rows[index-4:index+1])-1
    def value(role,default):
        component=components.get(role)
        return default if role==disabled or component is None else score(component['values'][index],component['mapping'])
    entry=value('ENTRY',1. if momentum>0 else -1.)
    exit_=value('EXIT',-1. if momentum>0 else 1.)
    if disabled=='ENTRY':entry=1.  # remove learned entry gate
    if disabled=='EXIT':exit_=-1.  # retain hard protection, remove learned exit
    # Long-only, exit-first, fixed hard exposure and bounded price distances.
    target=0. if account.quantity and exit_>.5 else RISK['maximum_exposure'] if (account.quantity or entry>0) else 0.
    stop_fraction=max(RISK['minimum_stop_fraction'],min(RISK['maximum_stop_fraction'],.025+value('STOP_LOSS',0)*.0075))
    if disabled=='STOP_LOSS':stop_fraction=RISK['maximum_stop_fraction']
    profit_fraction=max(RISK['minimum_profit_fraction'],min(RISK['maximum_profit_fraction'],.045+value('TAKE_PROFIT',0)*.015))
    return {'state':'SUCCEEDED','target_exposure':target,'order_type':'MARKET',
            'stop_loss_price':close*(1-stop_fraction),'take_profit_price':None if disabled=='TAKE_PROFIT' else close*(1+profit_fraction),
            'reason':'FROZEN_ROLE_COMPOSITION','risk_contract':VERSION}


def replay_roles(rows,components,segment,execution,*,disabled=None):
    selected=tuple(rows[:segment['stop']+1])
    config=ExecutionConfig.model_validate(execution)
    return replay(selected,None,config=config,expected_opens=[row['open_time'] for row in selected],
        decision=lambda index,account:role_decision(selected,index,account,components,start=segment['start'],stop=segment['stop'],disabled=disabled))


_PUBLIC_REASONS = frozenset({
    'FACTOR_SYNTAX_INVALID', 'FACTOR_LAMBDA_FORBIDDEN', 'FACTOR_SOURCE_BUDGET',
    'FACTOR_LOOKBACK_BUDGET', 'FACTOR_FUTURE_REFERENCE', 'FACTOR_EXPRESSION_INVALID',
    'FACTOR_CONTEXT_FORBIDDEN', 'FACTOR_OPERATOR_FORBIDDEN', 'FACTOR_VARIANCE_REQUIRED',
    'FACTOR_COVERAGE_REQUIRED', 'FACTOR_VALUE_MISSING', 'DUPLICATE_ROLE_FORMULA',
    'DUPLICATE_ROLE_SIGNAL', 'ROLE_POSITION_PATH_REQUIRED',
})


def _rejection_code(error):
    # Never echo source text, expression diagnostics or values from a market row.
    if isinstance(error, RecursionError):
        return 'FACTOR_COMPLEXITY_LIMIT'
    if isinstance(error, ZeroDivisionError) or isinstance(error.__cause__, ZeroDivisionError):
        return 'FACTOR_DIVISION_BY_ZERO'
    if isinstance(error, EvaluationUnavailable):
        return 'FACTOR_COMPLEXITY_LIMIT' if error.code == 'BUDGET_EXCEEDED' else 'FACTOR_NUMERIC_UNAVAILABLE'
    if isinstance(error, ArithmeticError):
        return 'FACTOR_NUMERIC_UNAVAILABLE'
    return str(error) if str(error) in _PUBLIC_REASONS else 'ROLE_FORMULA_OR_PATH_REJECTED'


def _training_signal(role, values, fit):
    # The same positive affine transform yields the same training z-scores.
    # Never inspect selection or holdout to decide which hypothesis to keep.
    series = values[fit['fit_start']:fit['fit_stop']]
    return role, tuple(round(finite((x-fit['mean'])/fit['scale']), 10) for x in series)


def evaluate_proposals(proposals,rows,plan):
    batch=ProposalBatch.model_validate(proposals)
    if len(rows)!=plan['research_prefix_stop'] or len(rows)>=plan['segments']['holdout']['start']:
        raise ValueError('ROLE_RESEARCH_SCOPE_REQUIRED')
    output={'version':VERSION,'risk':RISK,'qualification':'SYNTHETIC_TECHNICAL_ONLY',
            'mapping_policy':'TRAIN_ONLY_NO_LABEL_FIT','candidates':[],'rejections':[],'series':{}}
    seen=set()
    accepted_signals=set()
    for ordinal,proposal in enumerate(batch.proposals):
        try:
            ir=compile_factor(proposal.formula)
            identity=canonical_hash({'role':proposal.role,'ir':ir})
            if identity in seen:raise ValueError('DUPLICATE_ROLE_FORMULA')
            seen.add(identity)
            values=vector(ir,rows)
            fit=mapping(values,plan['segments']['train'])
            signal=_training_signal(proposal.role,values,fit)
            if signal in accepted_signals:
                raise ValueError('DUPLICATE_ROLE_SIGNAL')
            component={'values':values,'mapping':fit}
            reports={name:replay_roles(rows,{proposal.role:component},plan['segments'][name],plan['execution']) for name in ('train','selection')}
            if any(report['metrics']['trade_count']==0 for report in reports.values()):raise ValueError('ROLE_POSITION_PATH_REQUIRED')
            candidate={'candidate_hash':identity,'ordinal':ordinal,'role':proposal.role,'name':proposal.name,
                'hypothesis':proposal.hypothesis,'formula':proposal.formula,'ir':ir,'mapping':fit,
                'role_reports':{name:{'header':{key:value for key,value in report.items() if key not in SERIES},'metrics':report['metrics'],'report_hash':canonical_hash(report),
                    'position_decisions':sum(float(item['position_quantity'])>0 for item in report['decisions'])} for name,report in reports.items()},
                'component_qualification':'TECHNICAL_ROLE_COMPUTATION_ONLY','formal_factor_qualified':False}
            series={identity+':values':[{'observed_at':row['close_time'],'value':value} for row,value in zip(rows,values)]}
            for name,report in reports.items():
                for field in SERIES:series[identity+':'+name+':'+field]=report[field]
            accepted_signals.add(signal)
            output['candidates'].append(candidate)
            output['series'].update(series)
        except (ValueError,ArithmeticError,RecursionError) as error:
            output['rejections'].append({'ordinal':ordinal,'role':proposal.role,'reason':_rejection_code(error)})
    output['covered_roles']=sorted({candidate['role'] for candidate in output['candidates']})
    return output
