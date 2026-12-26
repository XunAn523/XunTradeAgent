"""Frozen, additive policies. A missing v2 policy must never become v1."""
from platforms.factor_hub.domain.mining_contracts import canonical_hash

V1 = 'workflow-strategy-bundle-v1'
V2 = 'workflow-strategy-bundle-v2'
GATES = {'version':'synthetic-bundle-technical-gates-v1','minimum_train_bars':120,'minimum_selection_bars':40,
         'minimum_holdout_bars':40,'minimum_trade_count':2,'minimum_net_profit_exclusive':0.,'maximum_drawdown':.20,
         'scope':'SYNTHETIC_TECHNICAL_ONLY','real_alpha_qualified':False}
CURRENT = {**GATES, 'version':'synthetic-bundle-technical-gates-v2',
           'execution_quality':'execution-quality-v1', 'minimum_completed_roundtrips':1,
           'minimum_closed_net_profit_exclusive':'0', 'minimum_realized_net_profit_exclusive':'0',
           'stress_scope':'LEADING_SELECTION_ONLY_DIAGNOSTIC', 'extra_slippage_bps':5,
           'ranking':'CLOSED_NET_THEN_MARKED_NET_THEN_HASH'}


def frozen_policy(plan):
    version = plan.get('version')
    if version in ('workflow-role-study-v1','workflow-future-role-study-v1') and 'qualification_policy' not in plan:
        return V1, dict(GATES)
    if (version in ('workflow-role-study-v2','workflow-future-role-study-v2')
            and canonical_hash(plan.get('qualification_policy')) == canonical_hash(CURRENT)):
        return V2, dict(CURRENT)
    raise ValueError('INVALID_FROZEN_QUALIFICATION_POLICY')


def research_count(plan, count):
    # One additional replay for the leading selection trial, even when all
    # strategies fail. No prediction or qualification is based on that replay.
    version, _ = frozen_policy(plan)
    if type(count) is not int or not 1 <= count <= plan['limits']['combinations']:
        raise ValueError('BUNDLE_RESEARCH_COUNT_INVALID')
    return 2*count + int(version == V2)
