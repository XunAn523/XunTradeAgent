import { useEffect, useRef, useState } from 'react';
import { useTaskPolling } from '../../hooks/useTaskPolling';
import { requestJson } from '../../services/http';

type History = { runs: Array<{ run_id: string; state: string; engine_id: string }>;
  factors: Array<{ factor_id: string; formula_text: string; revision: number; state: string; validation_state: string; validation_origin: string; created_from_run_id: string }>;
  total_runs: number; total_factors: number };

export default function LegacyResearch() {
  const [open, setOpen] = useState(false);
  const [offset, setOffset] = useState(0);
  const [id, setId] = useState('');
  const [record, setRecord] = useState<unknown>(null);
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const controller = useRef<AbortController | null>(null);
  useEffect(() => () => controller.current?.abort(), []);
  const history = useTaskPolling(open ? String(offset) : null, (_, signal) => requestJson<History>('/v1/factor-mining/legacy-history?limit=20&offset=' + offset, { signal }), () => true);
  const read = async (runId: string) => {
    const current = new AbortController(); controller.current?.abort(); controller.current = current; setBusy(true); setError(''); setRecord(null);
    try { const value = await requestJson('/v1/factor-runs/' + encodeURIComponent(runId), { signal: current.signal }); if (!current.signal.aborted) setRecord(value); }
    catch (failure) { if (!current.signal.aborted) setError(failure instanceof Error ? failure.message : '读取失败'); }
    finally { if (!current.signal.aborted) setBusy(false); }
  };
  return <details className="research-panel" onToggle={(event) => setOpen(event.currentTarget.open)}><summary>旧实验任务和因子（兼容读取）</summary><p>以下是 LEGACY 来源。原 VALIDATED/PASSED 状态仅作为历史原值保留，不代表已通过 F1 独立评价，也不会作为新任务候选。</p>
    {history.error && <p role="alert" className="research-error">{history.error}</p>}
    {history.value && <><div className="research-actions"><button disabled={!offset} onClick={() => setOffset(offset - 20)}>上一页旧记录</button><button disabled={offset + 20 >= Math.max(history.value!.total_runs, history.value!.total_factors)} onClick={() => setOffset(offset + 20)}>下一页旧记录</button></div>
      <div className="research-table"><table><thead><tr><th>旧任务</th><th>引擎 / 原状态</th><th>读取</th></tr></thead><tbody>{history.value.runs.map((run) => <tr key={run.run_id}><td>{run.run_id}</td><td>{run.engine_id} / {run.state}</td><td><button disabled={busy} onClick={() => void read(run.run_id)}>读取此旧任务</button></td></tr>)}</tbody></table></div>
      <div className="research-table"><table><thead><tr><th>旧因子 / 修订</th><th>原状态</th><th>验证来源</th><th>原任务报告</th></tr></thead><tbody>{history.value.factors.map((factor) => <tr key={`${factor.factor_id}:${factor.revision}`}><td>{factor.formula_text} / r{factor.revision}<small>{factor.factor_id}</small></td><td>{factor.state} / {factor.validation_state}</td><td>{factor.validation_origin} · 正式发布不合格</td><td><button disabled={busy} onClick={() => void read(factor.created_from_run_id)}>读取原始证据</button></td></tr>)}</tbody></table></div></>}
    <div className="research-actions"><label>旧任务 ID<input value={id} onChange={(event) => setId(event.target.value)} /></label><button disabled={!id || busy} onClick={() => void read(id)}>读取旧任务原记录</button></div>
    {error && <p role="alert" className="research-error">{error}</p>}{record !== null && <pre>{JSON.stringify(record, null, 2)}</pre>}
  </details>;
}
