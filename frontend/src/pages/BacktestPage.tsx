import DatasetSnapshotPicker from '../components/research/DatasetSnapshotPicker';
import { useEffect, useRef, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import BacktestReport from '../components/research/BacktestReport';
import { useTaskPolling } from '../hooks/useTaskPolling';
import { cancelReplay, createReplay, getReplay, isReplayTerminal, listReplays, type ReplayMode, type ReplayRequest, type ReplayRun } from '../services/backtestApi';
import { requestJson } from '../services/http';

type Choice = { id: string; revision: number; label: string; mode: ReplayMode };
const uuid = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;

export default function BacktestPage() {
  const [params, setParams] = useSearchParams();
  const initialMode = params.get('mode') === 'strategy' ? 'USER_STRATEGY' : 'FACTOR';
  const [manualResource, setManualResource] = useState(false);
  const [mode, setMode] = useState<ReplayMode>(initialMode);
  const [resource, setResource] = useState(params.get('resource') ?? '');
  const [revision, setRevision] = useState(params.get('revision') ?? '1');
  const [snapshot, setSnapshot] = useState(params.get('snapshot') ?? '');
  const [scope, setScope] = useState<ReplayRequest['scope']>(initialMode === 'FACTOR' ? 'FACTOR_HOLDOUT_REPLAY' : 'EXPLORATORY');
  const [cash, setCash] = useState('1000000');
  const [position, setPosition] = useState('0');
  const [commission, setCommission] = useState('0.0003');
  const [minimumFee, setMinimumFee] = useState('5');
  const [tax, setTax] = useState('0.0005');
  const [slippage, setSlippage] = useState('5');
  const [choices, setChoices] = useState<Choice[]>([]);
  const [history, setHistory] = useState<ReplayRun[]>([]);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState('指定已发布修订及快照后创建任务，由回测服务处理。');
  const [legacyId, setLegacyId] = useState('');
  const [legacy, setLegacy] = useState<unknown>(null);
  const command = useRef<AbortController | null>(null);
  const taskId = params.get('run');
  const creating = params.get('view') === 'new' || Boolean(params.get('resource') && !taskId);
  const showList = () => setParams(current => { const next = new URLSearchParams(current); next.delete('run'); next.delete('view'); next.delete('resource'); return next; });
  const showCreate = () => setParams(current => { const next = new URLSearchParams(current); next.set('view', 'new'); next.delete('run'); return next; });
  const task = useTaskPolling(taskId, getReplay, isReplayTerminal);
  const frozen = scope === 'FACTOR_HOLDOUT_REPLAY';
  const valid = uuid.test(resource) && uuid.test(snapshot) && /^[1-9]\d*$/.test(revision)
    && Number(revision) <= 1000000 && (frozen || [cash, position, commission, minimumFee, tax, slippage].every((value) => value.trim() !== '' && Number.isFinite(Number(value)) && Number(value) >= 0) && Number(cash) > 0);

  useEffect(() => () => command.current?.abort(), []);
  useEffect(() => {
    const controller = new AbortController();
    const load = async () => {
      const results = await Promise.allSettled([
        requestJson<{ items: Array<{ factor_id: string; revision: number; state: string; canonical_name: string }> }>('/v1/factor-mining/factors?limit=100', { signal: controller.signal }),
        requestJson<{ strategies: Array<{ strategy_id: string; name: string; current_revision: number | null }> }>('/v1/user-strategies', { signal: controller.signal }),
      ]);
      if (controller.signal.aborted) return;
      const values: Choice[] = [];
      if (results[0].status === 'fulfilled') values.push(...results[0].value.items.filter((item) => item.state === 'PUBLISHED').map((item) => ({ id: item.factor_id, revision: item.revision, label: item.canonical_name, mode: 'FACTOR' as const })));
      if (results[1].status === 'fulfilled') values.push(...results[1].value.strategies.filter((item) => item.current_revision !== null).map((item) => ({ id: item.strategy_id, revision: item.current_revision!, label: item.name, mode: 'USER_STRATEGY' as const })));
      setChoices(values);
    };
    void load();
    return () => controller.abort();
  }, []);
  useEffect(() => {
    const controller = new AbortController();
    void listReplays(controller.signal).then((value) => { if (!controller.signal.aborted) setHistory(value.items); })
      .catch((error: Error) => { if (!controller.signal.aborted) setNotice(error.message); });
    return () => controller.abort();
  }, [taskId, task.value?.state]);

  const selectRun = (id: string) => setParams((current) => { const next = new URLSearchParams(current); next.set('run', id); next.delete('view'); return next; });
  const start = async () => {
    if (!valid || busy) return;
    const controller = new AbortController(); command.current?.abort(); command.current = controller;
    setBusy(true);
    const payload: ReplayRequest = { mode, resource_id: resource, revision: Number(revision), snapshot_id: snapshot, scope, initial_position: frozen ? '0' : position };
    if (!frozen) payload.execution = { initial_cash: cash, commission_rate: commission, minimum_commission: minimumFee, sell_tax_rate: tax, slippage_bps: slippage };
    try {
      const result = await createReplay(payload, controller.signal);
      if (!controller.signal.aborted) { selectRun(result.run.run_id); setNotice('任务已保存，等待回测服务处理。'); }
    } catch (error) { if (!controller.signal.aborted) setNotice(error instanceof Error ? error.message : '创建任务失败'); }
    finally { if (!controller.signal.aborted) setBusy(false); }
  };
  const cancel = async () => {
    if (!taskId || busy) return;
    const controller = new AbortController(); command.current?.abort(); command.current = controller; setBusy(true);
    try { await cancelReplay(taskId, controller.signal); if (!controller.signal.aborted) task.refresh(); }
    catch (error) { if (!controller.signal.aborted) setNotice(error instanceof Error ? error.message : '取消失败'); }
    finally { if (!controller.signal.aborted) setBusy(false); }
  };
  const readLegacy = async () => {
    const controller = new AbortController(); command.current?.abort(); command.current = controller; setBusy(true);
    try {
      const value = await requestJson(`/v1/backtest-runs/${encodeURIComponent(legacyId)}`, { signal: controller.signal });
      if (!controller.signal.aborted) setLegacy(value);
    } catch (error) { if (!controller.signal.aborted) setNotice(error instanceof Error ? error.message : '读取失败'); }
    finally { if (!controller.signal.aborted) setBusy(false); }
  };

  return <section className="page page--scroll research-workspace">
    <header><h2>版本回测</h2><span>沪市普通主板 · 日频 · 现金长仓</span></header>
    {resource && <Link to={mode === 'FACTOR' ? `/factors?factor=${resource}&revision=${revision}` : `/strategies?strategy=${resource}&view=versions`}>返回原{mode === 'FACTOR' ? '因子修订' : '策略版本'}</Link>}
    <nav className="research-actions"><button type="button" onClick={showList}>回测列表</button><button type="button" className="primary-button" onClick={showCreate}>新建回测</button></nav>
    {creating && <section className="research-panel"><h3>创建回测</h3>
      <p>决策在收盘后确定，下一根可成交行情执行。费用、滑点、数量及 T+1 规则随报告冻结。</p>
      <fieldset className="research-form" disabled={busy}>
        <label>回测类型<select value={mode} onChange={(event) => { const next = event.target.value as ReplayMode; setMode(next); setScope(next === 'FACTOR' ? 'FACTOR_HOLDOUT_REPLAY' : 'EXPLORATORY'); setResource(''); }}><option value="FACTOR">已发布 F1 因子</option><option value="USER_STRATEGY">已发布自定义策略</option></select></label>
        {!manualResource && <label>从已发布版本选择<select value={choices.findIndex(item => item.id === resource && item.revision === Number(revision) && item.mode === mode)} onChange={(event) => { const item = choices[Number(event.target.value)]; setResource(item.id); setRevision(String(item.revision)); }}><option value="-1" disabled>{resource ? `指定版本 r${revision} · ${resource.slice(-8)}` : '选择已发布版本'}</option>{choices.map((item, index) => item.mode === mode && <option key={`${item.id}:${item.revision}`} value={index}>{item.label} · r{item.revision}</option>)}</select></label>}
        <label><input type="checkbox" checked={manualResource} onChange={event => setManualResource(event.target.checked)} /> 按 ID 指定历史修订</label>
        {manualResource && <>
        <label>资源 ID<input value={resource} onChange={(event) => setResource(event.target.value.trim())} placeholder="UUID" /></label>
        <label>明确修订<input type="number" min="1" step="1" value={revision} onChange={(event) => setRevision(event.target.value)} /></label>
        </>}
        <DatasetSnapshotPicker value={snapshot} onChange={setSnapshot} disabled={busy} />
        <label>回放范围<select value={scope} onChange={(event) => setScope(event.target.value as ReplayRequest['scope'])}>{mode === 'FACTOR' && <option value="FACTOR_HOLDOUT_REPLAY">原留出段复现</option>}<option value="EXPLORATORY">探索回放</option></select></label>
        {!frozen && <details><summary>探索回放费用与初始持仓</summary><label>初始现金<input value={cash} onChange={(event) => setCash(event.target.value)} /></label><label>初始持仓数量<input value={position} onChange={(event) => setPosition(event.target.value)} /></label><label>佣金率<input value={commission} onChange={(event) => setCommission(event.target.value)} /></label><label>最低佣金<input value={minimumFee} onChange={(event) => setMinimumFee(event.target.value)} /></label><label>卖出税率<input value={tax} onChange={(event) => setTax(event.target.value)} /></label><label>滑点（bps）<input value={slippage} onChange={(event) => setSlippage(event.target.value)} /></label></details>}
      </fieldset>
      {frozen && <p>沿用原独立验证的快照、初始现金、费用和映射，初始持仓为零；该留出段已经使用，复现不构成新的独立检验。</p>}
      <div className="research-actions"><button disabled={!valid || busy} onClick={() => void start()}>创建回测任务</button><span role="status">{notice}</span></div>
    </section>}
    {!creating && <section className="research-panel"><header><h3>任务与历史</h3>{task.value && !isReplayTerminal(task.value) && <button disabled={busy || task.value.cancel_requested} onClick={() => void cancel()}>取消任务</button>}</header>
      {taskId && <p data-testid="replay-status">{taskId} · {task.value?.state ?? '读取中'} · 尝试 {task.value?.attempt_count ?? '—'}{task.value?.error_reason && ` · ${task.value.error_reason}`}</p>}
      {task.error && <p className="research-error" role="alert">{task.error} <button onClick={task.refresh}>重新读取</button></p>}
      {!taskId && <div className="research-history">{history.map((item) => <button key={item.run_id} aria-pressed={taskId === item.run_id} onClick={() => selectRun(item.run_id)}>{item.state} · r{item.request.revision} · {item.run_id.slice(-8)}</button>)}</div>}
    </section>}
    {!creating && task.value?.report && <BacktestReport key={taskId} report={task.value.report} hash={task.value.result_hash} runId={task.value.run_id} />}
    <details className="research-panel"><summary>读取旧版报告</summary><p>旧报告按原版本保留，不在读取时改算。旧模型的费用和空头假设以原报告为准。</p><div className="research-actions"><label>旧报告 ID <input value={legacyId} onChange={(event) => setLegacyId(event.target.value)} /></label><button disabled={!legacyId || busy} onClick={() => void readLegacy()}>读取原报告</button></div>{legacy !== null && <pre>{JSON.stringify(legacy, null, 2)}</pre>}</details>
  </section>;
}
