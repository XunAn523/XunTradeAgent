"""Descriptive attribution over verified reports; no causal or holdout claims."""
from collections import Counter
from decimal import Decimal, InvalidOperation

from platforms.factor_hub.domain.mining_contracts import canonical_hash


def describe(report, expected_hash):
    if canonical_hash(report) != expected_hash:
        raise ValueError('ATTRIBUTION_REPORT_HASH_MISMATCH')
    if report.get('schema_version')!='versioned-backtest-report-v1':
        raise ValueError('ATTRIBUTION_REPORT_VERSION_UNSUPPORTED')
    if report.get('engine_version')!='cash-equity-backtest-v2':
        raise ValueError('ATTRIBUTION_ENGINE_UNSUPPORTED')
    required={'metrics','equity_curve','observations','trades','rejected','decisions','scope'}
    if not required<=report.keys():
        raise ValueError('ATTRIBUTION_REPORT_INCOMPLETE')
    for name in ('equity_curve','observations','trades','rejected','decisions'):
        if not isinstance(report[name],list) or len(report[name])>100001:
            raise ValueError('ATTRIBUTION_SERIES_INVALID')
    metrics=report['metrics']
    if not isinstance(report['scope'],dict) or any(not isinstance(r,dict) for name in ('trades','rejected','decisions','observations') for r in report[name]):
        raise ValueError('ATTRIBUTION_RECORD_INVALID')
    if not isinstance(metrics,dict) or metrics.get('trade_count')!=len(report['trades']):
        raise ValueError('ATTRIBUTION_TRADE_COUNT_DIFFERS')
    try:
        amounts=[Decimal(str(trade['fees'])) for trade in report['trades']]
        if any(not fee.is_finite() or fee<0 for fee in amounts):
            raise ValueError('ATTRIBUTION_FEE_INPUT_INVALID')
        fees=sum(amounts,Decimal(0))
        reported=Decimal(str(metrics['total_fees']))
        if not fees.is_finite() or not reported.is_finite() or fees<0 or fees!=reported:
            raise ValueError('ATTRIBUTION_FEE_TOTAL_DIFFERS')
    except (KeyError,InvalidOperation,TypeError) as error:
        raise ValueError('ATTRIBUTION_FEE_INPUT_INVALID') from error
    counts=Counter(str(item.get('reason','UNKNOWN')) for item in report['rejected'])
    exits=Counter(str(item.get('reason','UNSPECIFIED')) for item in report['trades'])
    # Old EXPLORATORY/replayed-holdout reports have no authoritative research-window grant.
    # This summary is readable alongside the original report, never an LLM feedback capability.
    return {'contract_version':'backtest-attribution-v1','source_report_hash':expected_hash,
            'evidence_strength':'DESCRIPTIVE_ONLY','feedback_allowed':False,
            'reason':'REPLAYED_HOLDOUT_NOT_NEW_EVIDENCE' if report['scope'].get('interpretation')=='REPLAY_OF_ALREADY_EXPOSED_HOLDOUT' else 'RESEARCH_SCOPE_NOT_AUTHORIZED',
            'trade_count':len(report['trades']),'decision_count':len(report['decisions']),
            'rejection_counts':dict(sorted(counts.items())),'trade_reason_counts':dict(sorted(exits.items())),
            'direct_ledger_fees':str(fees),'cost_counterfactual':'NOT_RUN',
            'optimization_plan':{'state':'REVIEW_REQUIRED','target':'SCOPE_REVIEW',
                                 'allowed_changes':[],'automatic_child_allowed':False},
            'llm_feedback':None}
