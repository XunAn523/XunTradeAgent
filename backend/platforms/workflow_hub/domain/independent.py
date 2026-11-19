from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.bundles import replay_bundle,qualification,SERIES


def independent_backtest(bundle,rows,plan):
    if len(rows)!=plan['segments']['holdout']['stop']+1:raise ValueError('INDEPENDENT_FIXED_INPUT_REQUIRED')
    report=replay_bundle(bundle,rows,plan,'holdout')
    return {'version':'workflow-independent-bundle-v1','bundle_hash':bundle['bundle_hash'],
        'scope':'SYNTHETIC_TECHNICAL_ONLY','header':{key:value for key,value in report.items() if key not in SERIES},
        'report_hash':canonical_hash(report),'qualification':qualification(report,'holdout'),
        'series':{key:report[key] for key in SERIES},'feedback_allowed':False,'llm_feedback':None,
        'real_alpha_qualified':False,'live_qualified':False,'component_qualification':False}
