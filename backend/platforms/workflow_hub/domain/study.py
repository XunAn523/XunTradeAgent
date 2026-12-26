"""Fixed OHLCV research boundaries; no phase may relabel exposed holdout rows."""
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.workflow_hub.domain.qualification_policy import CURRENT


def study_plan(row_count, *, legacy=False):
    train_end=int(row_count*.6)
    selection_end=int(row_count*.8)
    segments={'train':{'start':30,'stop':train_end-1},
              'selection':{'start':train_end+1,'stop':selection_end-1},
              'holdout':{'start':selection_end+1,'stop':row_count-1}}
    if any(segments[name]['stop']-segments[name]['start']<minimum for name,minimum in [('train',120),('selection',40),('holdout',40)]):
        raise ValueError('STUDY_EFFECTIVE_SAMPLES_INSUFFICIENT')
    revision = ({'version':'workflow-role-study-v1'} if legacy else
                {'version':'workflow-role-study-v2','qualification_policy':dict(CURRENT)})
    return {**revision,'segments':segments,'label_horizon':1,'warmup':30,'purge_gap':1,
            'maximum_expression_lookback':30,'research_prefix_stop':selection_end,
            'selection_method':'FIXED_SINGLE_INSTRUMENT','roles':['ENTRY','EXIT','TAKE_PROFIT','STOP_LOSS'],
            'limits':{'candidates':16,'combinations':8,'backtests':24,'model_requests':8},
            'execution':ExecutionConfig().model_dump(mode='json'),
            'qualification':'TECHNICAL_SCOPE_IS_NOT_REAL_ALPHA',
            'publication':'NO_AUTOMATIC_FORMAL_FACTOR_PUBLICATION'}


def future_study_plan(known_count,*,declared_at,known_last_close,legacy=False):
    """All currently exposed rows are research; the new holdout is strictly future."""
    if known_count+59>10000:raise ValueError('STUDY_EFFECTIVE_SAMPLES_EXCEED_BUDGET')
    plan=study_plan(known_count,legacy=legacy)
    plan['version']='workflow-future-role-study-v1' if legacy else 'workflow-future-role-study-v2'
    plan['segments']['selection']['stop']=known_count-2
    plan['segments']['holdout']={'start':known_count+1,'stop':known_count+58}
    plan['research_prefix_stop']=known_count
    plan['future_holdout']={'version':'future-first-reviewed-sessions-v1','known_count':known_count,
        'declared_at':declared_at,'known_last_close':known_last_close,'session_count':59,'purge_sessions':1,
        'minimum_measured_sessions':58,'rule':'FIRST_REVIEWED_OPENS_AFTER_MAX_DECLARATION_AND_KNOWN_CLOSE',
        'bundle_selection_before_first_open':True,'reuse_exposed_holdout':False}
    return plan
