class PaperAdmissionDenied(ValueError):
    pass


def qualification_for_paper(row,now):
    if (not row['passed'] or row['scope']!='SYNTHETIC_PAPER_ONLY' or row['real_alpha_qualified'] or row['live_qualified']):
        raise PaperAdmissionDenied('SYNTHETIC_BUNDLE_QUALIFICATION_REQUIRED')
    if not row['valid_from']<=now<row['valid_to']:raise PaperAdmissionDenied('BUNDLE_QUALIFICATION_NOT_CURRENT')
    if row.get('revoked',False):raise PaperAdmissionDenied('BUNDLE_QUALIFICATION_REVOKED')


PAPER_TARGET_POLICY={'version':'workflow-paper-target-v1','decision_source':'QUANT_STRATEGY',
    'storage_broker':'workflow_bundle_paper_v1','execution_order_policy':'day-orders-sized-to-participation-v1',
    'physical_acceptance_before_next_open':True,'aggregate_protection':True,'preserve_algebraic_protection_levels':True,
    'minimum_runtime_sessions':3,'history_limit':10000,'data_label':'模拟数据 · 自有合成行情 · 仅 Paper 稳定性验证',
    'real_alpha_qualified':False,'live_qualified':False}
