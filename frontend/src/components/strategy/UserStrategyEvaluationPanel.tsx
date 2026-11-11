import DatasetSnapshotPicker from '../research/DatasetSnapshotPicker';
import { useEffect, useRef, useState } from 'react';
import { evaluateUserStrategy, getUserStrategyEvaluation, type UserStrategy, type UserStrategyEvaluation } from '../../services/userStrategyApi';

export default function UserStrategyEvaluationPanel({ strategy }: { strategy: UserStrategy }) {
  const [revision, setRevision] = useState(strategy.current_revision ?? 0);
  const [snapshotId, setSnapshotId] = useState('');
  const [asOf, setAsOf] = useState('');
  const [quantity, setQuantity] = useState('0');
  const [cash, setCash] = useState('100000');
  const [contextVersion, setContextVersion] = useState('research-v1');
  const [runId, setRunId] = useState('');
  const [run, setRun] = useState<UserStrategyEvaluation | null>(null);
  const [error, setError] = useState('');
  const [running, setRunning] = useState(false);
  const active = useRef<AbortController | null>(null);
  useEffect(() => () => active.current?.abort(), []);
  useEffect(() => { setRevision(strategy.current_revision ?? 0); setRun(null); }, [strategy.current_revision]);

  const execute = async (read = false) => {
    active.current?.abort();
    const controller = new AbortController();
    active.current = controller;
    setRunning(true);
    setError('');
    setRun(null);
    try {
      if (!read && (!Number.isFinite(Number(quantity)) || !Number.isFinite(Number(cash)) || Number(cash) < 0)) throw new Error('持仓和现金必须是有效数字，现金不能为负。');
      if (!read && asOf.trim() && !/(?:Z|[+-]\d{2}:\d{2})$/i.test(asOf.trim())) throw new Error('请填写带时区的 ISO 决策时间。');
      const at = !read && asOf.trim() ? new Date(asOf) : null;
      if (at && Number.isNaN(at.valueOf())) throw new Error('请填写带时区的 ISO 决策时间。');
      const result = read ? await getUserStrategyEvaluation(runId.trim(), controller.signal)
        : await evaluateUserStrategy(strategy.strategy_id, revision, {
          snapshot_id: snapshotId.trim(), as_of: at?.toISOString() ?? null,
          position: { version: contextVersion, quantity: Number(quantity), cash: Number(cash) },
        }, controller.signal);
      if (controller.signal.aborted) return;
      if (result.run.input.strategy_id !== strategy.strategy_id) throw new Error('该运行记录属于其他策略。');
      setRun(result.run);
      setRunId(result.run.run_id);
    } catch (failure) {
      if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : '研究评估失败。');
    } finally {
      if (!controller.signal.aborted) setRunning(false);
    }
  };

  return <section className="strategy-authoring-validation strategy-evaluation" aria-label="单次研究评估">
    <header><span>单次研究评估</span><small>使用指定发布修订和固定快照</small></header>
    <p>结果表达目标敞口。草稿修改不影响已发布版本；本次评估保存研究记录。</p>
    <form onSubmit={(event) => { event.preventDefault(); void execute(); }}>
      <fieldset disabled={running}>
        <label>发布修订<select aria-label="评估策略修订" value={revision} onChange={(event) => setRevision(Number(event.target.value))}>
          {!strategy.revisions.length && <option value={0}>先发布一个版本</option>}
          {strategy.revisions.filter((item) => item.state === 'PUBLISHED').map((item) => <option key={item.revision} value={item.revision}>revision {item.revision}</option>)}
        </select></label>
        <DatasetSnapshotPicker label="评估快照" value={snapshotId} onChange={setSnapshotId} disabled={running} />
        <label>决策时间<input aria-label="评估决策时间" value={asOf} onChange={(event) => setAsOf(event.target.value)} placeholder="留空使用快照最后一根闭合 K 线" /></label>
        <label>持仓数量<input aria-label="评估持仓数量" required type="number" step="any" value={quantity} onChange={(event) => setQuantity(event.target.value)} /></label>
        <label>可用现金<input aria-label="评估可用现金" required type="number" min={0} step="any" value={cash} onChange={(event) => setCash(event.target.value)} /></label>
        <label>持仓上下文版本<input aria-label="评估持仓版本" required maxLength={80} value={contextVersion} onChange={(event) => setContextVersion(event.target.value)} /></label>
        <button className="secondary-button" disabled={!revision} type="submit">{running ? '评估中…' : '运行研究评估'}</button>
      </fieldset>
    </form>
    <div className="strategy-evaluation__history"><input aria-label="历史评估运行 ID" placeholder="运行 ID" value={runId} onChange={(event) => setRunId(event.target.value)} disabled={running} /><button type="button" className="toolbar-button" disabled={running || !runId.trim()} onClick={() => void execute(true)}>读取运行记录</button></div>
    {error && <p role="alert">{error}</p>}
    {run && <div role="status"><p>评估状态：{run.result.state} · revision {run.input.revision} · {run.input.as_of}</p>
      <p>目标敞口：{run.result.target_exposure === null ? '不可计算' : `${(run.result.target_exposure * 100).toFixed(2)}%`} · {run.result.action ?? run.result.reason}</p>
      {Object.keys(run.result.factor_references ?? {}).length > 0 && <div aria-label="固定因子上下文">
        <p>因子原始值</p><dl className="strategy-evaluation__factors">{Object.entries(run.result.factor_references ?? {}).map(([alias, reference]) => <div key={alias}>
          <dt>{alias}：</dt><dd>{run.result.factor_context?.[alias] == null ? '不可计算' : run.result.factor_context[alias]?.toPrecision(8)} · revision {reference.revision}
          <details><summary>因子引用</summary><p>{reference.factor_id}</p><p>求值器：{reference.evaluator_version}</p><p>公式摘要：{reference.formula_hash}</p><p>独立报告：{reference.validation_report_id}</p></details>
        </dd></div>)}</dl>
      </div>}
      {run.result.message && <p>{run.result.message}</p>}<p>运行 ID：{run.run_id}</p><details><summary>结果证明</summary><p>快照：{run.input.snapshot_id}</p><p>结果摘要：{run.result.result_hash}</p></details>
    </div>}
  </section>;
}
