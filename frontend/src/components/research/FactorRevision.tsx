import { useEffect, useRef, useState } from 'react';
import { Link } from 'react-router-dom';
import { useTaskPolling } from '../../hooks/useTaskPolling';
import { getFactorRevision, publishRevision, revokeRevision } from '../../services/miningApi';
import { requestJson } from '../../services/http';
import AxisSeriesChart from '../charts/AxisSeriesChart';
import { numberText } from './BacktestReport';
import FactorReferences from './FactorReferences';

export default function FactorRevision({ factorId, revision, onChanged }: { factorId: string; revision: number; onChanged: () => void }) {
  const detail = useTaskPolling(`${factorId}:${revision}`, (_, signal) => getFactorRevision(factorId, revision, signal), () => true);
  const [cost, setCost] = useState<'validation' | 'holdout'>('holdout');
  const [reason, setReason] = useState('');
  const [snapshot, setSnapshot] = useState('');
  const [values, setValues] = useState<Array<number | null> | null>(null);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState('');
  const [referencesOpen, setReferencesOpen] = useState(false);
  const controller = useRef<AbortController | null>(null);
  useEffect(() => () => controller.current?.abort(), []);
  const factor = detail.value;
  const act = async (action: 'publish' | 'revoke' | 'evaluate') => {
    if (!factor) return;
    const current = new AbortController(); controller.current?.abort(); controller.current = current; setBusy(true); setNotice('');
    try {
      if (action === 'publish') { await publishRevision(factor, current.signal); if (!current.signal.aborted) setNotice('指定修订已发布到研究库；未启用 Paper 执行。'); }
      else if (action === 'revoke') { await revokeRevision(factor, reason, current.signal); if (!current.signal.aborted) setNotice('指定修订已撤销，历史证据保留。'); }
      else {
        const result = await requestJson<{ evaluation: { values: Array<number | null>; valid_mask: boolean[] } }>(`/v1/factor-mining/factors/${factorId}/revisions/${revision}/evaluate`, {
          method: 'POST', signal: current.signal, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ snapshot_id: snapshot || factor.dataset_snapshot_id }),
        });
        if (!current.signal.aborted) setValues(result.evaluation.values.map((value, index) => result.evaluation.valid_mask[index] ? value : null));
      }
      if (!current.signal.aborted && action !== 'evaluate') { detail.refresh(); onChanged(); }
    } catch (error) { if (!current.signal.aborted) setNotice(error instanceof Error ? error.message : '操作失败'); }
    finally { if (!current.signal.aborted) setBusy(false); }
  };
  const report = factor?.report_metrics;
  const replay = report?.costs?.[cost];
  return <section className="research-panel" aria-label="因子修订详情"><header><h3>独立报告与指定版本</h3><button onClick={detail.refresh}>重新检查发布资格</button></header>
    {detail.error && <p role="alert" className="research-error">{detail.error}</p>}
    {factor && <><p><strong>{factor.formula_text}</strong> · {factor.state} · {factor.validation_origin} / {factor.validation_state} · 评价范围：{factor.report_scope ?? '未知'}</p>
      <details><summary>版本与数据证明</summary><dl className="research-facts"><div><dt>因子 / 明确修订</dt><dd>{factor.factor_id} / {factor.revision}</dd></div><div><dt>独立报告</dt><dd>{factor.validation_id ?? '缺失'}</dd></div><div><dt>执行器</dt><dd>{factor.engine_id} / {factor.evaluator_version}</dd></div><div><dt>公式 / 特征 / 算子摘要</dt><dd>{factor.formula_hash}<br />{factor.feature_hash}<br />{factor.operator_hash}</dd></div><div><dt>报告 SHA-256</dt><dd>{factor.report_hash ?? '缺失'}</dd></div><div><dt>输入快照</dt><dd>{factor.dataset_snapshot_id}</dd></div></dl>
      </details>
      <p data-testid="factor-publication-gate">服务端发布检查：{factor.can_publish ? '通过' : '未通过'} {factor.publication_reasons.join('；')}</p>
      <div className="research-actions"><button disabled={busy || !factor.can_publish || factor.publication_state === 'PUBLISHED'} onClick={() => void act('publish')}>发布此修订到研究库</button>{factor.publication_state === 'PUBLISHED' && <Link to={`/backtests?mode=factor&resource=${factor.factor_id}&revision=${factor.revision}&snapshot=${factor.dataset_snapshot_id}`}>复现此修订的原留出段</Link>}</div>
      {report && <><h4>最终留出独立评价</h4><div className="research-metrics"><div>报告结果<strong>{report.passed ? 'PASSED' : 'FAILED'}</strong></div><div>留出时序 IC<strong>{numberText(report.holdout?.time_series_pearson_ic)}</strong><small>{report.holdout?.status} / {report.holdout?.paired_samples ?? '—'} 对</small></div><div>全部尝试<strong>{report.trial_count}</strong></div></div><p className="research-error">{report.reasons.join('；')}</p>
        <div className="research-actions"><button aria-pressed={cost === 'validation'} onClick={() => setCost('validation')}>选择验证成本权益</button><button aria-pressed={cost === 'holdout'} onClick={() => setCost('holdout')}>最终留出成本权益</button></div><p>{cost === 'validation' ? '选择验证区间' : '最终留出区间'}的模拟交易权益，采用训练段冻结映射及原成本规则；这是交易回报曲线，不是原始因子或搜索分数。</p>
        {replay ? <><p>净回报 {numberText(replay.metrics.total_return, true)} · 费用 {numberText(replay.metrics.total_fees)} · {replay.engine_version}</p><div className="research-curve"><AxisSeriesChart series={[{ id: cost, label: cost === 'validation' ? '选择验证成本权益' : '最终留出成本权益', values: replay.equity_curve, color: '#0fedbe' }]} xAxisLabel="区间估值序号（含初始权益）" yAxisLabel="CNY 权益" ariaLabel="独立评价交易权益曲线" emptyText="成本评价不可用" /></div></> : <p>该报告没有可用的成本权益曲线。</p>}
      </>}
      <details><summary>冻结映射、执行定义与评价协议</summary><pre>{JSON.stringify({ definition: factor.execution_definition, mapping: factor.mapping_json, protocol: report?.protocol }, null, 2)}</pre></details>
      <details onToggle={(event) => setReferencesOpen(event.currentTarget.open)}><summary>查看策略引用</summary>{referencesOpen && <FactorReferences factorId={factorId} revision={revision} />}</details>
      <h4>原引擎公式重算</h4><p>只重算指定已发布公式，不训练、不重新拟合映射。留空使用原快照。</p><label>重算快照 ID<input disabled={busy} value={snapshot} onChange={(event) => { setSnapshot(event.target.value); setValues(null); }} placeholder={factor.dataset_snapshot_id} /></label><div className="research-actions"><button disabled={busy || factor.publication_state !== 'PUBLISHED'} onClick={() => void act('evaluate')}>按原执行器重算</button></div>
      {values && <div className="research-curve"><AxisSeriesChart series={[{ id: 'factor', label: '原始因子值', values, color: '#73b9ff' }]} xAxisLabel="输入 K 线序号" yAxisLabel="原始因子值" ariaLabel="已发布因子原始值曲线" emptyText="没有足够的有效值" /></div>}
      <details><summary>撤销此研究修订</summary><p>已被策略引用的修订不能撤销。已有引用和历史记录由服务端保护。</p><label>撤销原因<input maxLength={500} value={reason} onChange={(event) => setReason(event.target.value)} /></label><button disabled={busy || !reason.trim() || factor.state === 'REVOKED'} onClick={() => void act('revoke')}>撤销此修订</button></details>
    </>}
    {notice && <p role="status">{notice}</p>}
  </section>;
}
