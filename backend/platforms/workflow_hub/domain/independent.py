from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.bundles import replay_bundle,qualification,SERIES,verify


def verified_holdout(bundle,design,body):
    """Reconcile the frozen ledger without re-opening input rows or re-running the holdout."""
    plan=design['plan']
    verify(bundle,plan)
    report={**body['header'],**body['series']}
    if (set(body['series'])!=set(SERIES) or body['report_hash']!=canonical_hash(report)
            or not (bundle['bundle_hash']==body['bundle_hash']==report['bundle_hash'])
            or not (design['plan_hash']==body['plan_hash']==bundle['body']['plan_hash'])
            or not (design['snapshot_hash']==body['snapshot_hash']==bundle['body']['snapshot_hash'])
            or body['scope']!='SYNTHETIC_TECHNICAL_ONLY' or body['real_alpha_qualified'] is not False
            or body['component_qualification'] is not False or report['live_qualified'] is not False
            or body['feedback_allowed'] is not False or report['feedback_allowed'] is not False
            or body['llm_feedback'] is not None or body['live_qualified'] is not False
            or report['decision_segment']!=plan['segments']['holdout'] or report['disabled_role'] is not None
            or report['execution_config']!=plan['execution']
            or body['qualification']!=qualification(report,'holdout',plan=plan)):
        raise ValueError('INDEPENDENT_BUNDLE_EVIDENCE_MISMATCH')
    return body['qualification']['passed'] is True


def independent_backtest(bundle,rows,plan):
    if len(rows)!=plan['segments']['holdout']['stop']+1:raise ValueError('INDEPENDENT_FIXED_INPUT_REQUIRED')
    report=replay_bundle(bundle,rows,plan,'holdout')
    return {'version':'workflow-independent-bundle-v1','bundle_hash':bundle['bundle_hash'],
        'scope':'SYNTHETIC_TECHNICAL_ONLY','header':{key:value for key,value in report.items() if key not in SERIES},
        'report_hash':canonical_hash(report),'qualification':qualification(report,'holdout',plan=plan),
        'series':{key:report[key] for key in SERIES},'feedback_allowed':False,'llm_feedback':None,
        'real_alpha_qualified':False,'live_qualified':False,'component_qualification':False}
