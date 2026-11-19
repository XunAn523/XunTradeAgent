"""Fixed OHLCV research boundaries; no phase may relabel exposed holdout rows."""
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig


def study_plan(row_count):
    train_end=int(row_count*.6)
    selection_end=int(row_count*.8)
    segments={'train':{'start':30,'stop':train_end-1},
              'selection':{'start':train_end+1,'stop':selection_end-1},
              'holdout':{'start':selection_end+1,'stop':row_count-1}}
    if any(segments[name]['stop']-segments[name]['start']<minimum for name,minimum in [('train',120),('selection',40),('holdout',40)]):
        raise ValueError('STUDY_EFFECTIVE_SAMPLES_INSUFFICIENT')
    return {'version':'workflow-role-study-v1','segments':segments,'label_horizon':1,'warmup':30,'purge_gap':1,
            'maximum_expression_lookback':30,'research_prefix_stop':selection_end,
            'selection_method':'FIXED_SINGLE_INSTRUMENT','roles':['ENTRY','EXIT','TAKE_PROFIT','STOP_LOSS'],
            'limits':{'candidates':16,'combinations':8,'backtests':24,'model_requests':8},
            'execution':ExecutionConfig().model_dump(mode='json'),
            'qualification':'TECHNICAL_SCOPE_IS_NOT_REAL_ALPHA',
            'publication':'NO_AUTOMATIC_FORMAL_FACTOR_PUBLICATION'}
