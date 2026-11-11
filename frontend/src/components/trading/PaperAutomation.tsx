import DatasetSnapshotPicker from '../research/DatasetSnapshotPicker';
import { useEffect, useRef, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { useTaskPolling } from '../../hooks/useTaskPolling';
import { requestJson } from '../../services/http';
import { changePaperState, enablePaper, getPaperBinding, getPaperBindings, getPaperCapabilities, getPaperSignals, type PaperBinding } from '../../services/paperStrategyApi';
import type { UserStrategy, UserStrategySummary } from '../../services/userStrategyApi';
import PaperSignalInspector from './PaperSignalInspector';

const once = () => true;
const ongoing = () => false;
const uuid = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;
const loadStrategies = (_key: string, signal: AbortSignal) => requestJson<{ strategies: UserStrategySummary[] }>('/v1/user-strategies', { signal });
const loadStrategy = (id: string, signal: AbortSignal) => requestJson<{ strategy: UserStrategy }>(`/v1/user-strategies/${encodeURIComponent(id)}`, { signal });

export default function PaperAutomation({ view }: { view: string }) {
  const [params, setParams] = useSearchParams();
  const [strategy, setStrategy] = useState(params.get('strategy') ?? '');
  const [revision, setRevision] = useState(params.get('revision') ?? '');
  const [snapshot, setSnapshot] = useState(params.get('snapshot') ?? '');
  const [offset, setOffset] = useState(0);
  const [signalOffset, setSignalOffset] = useState(0);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState('研究发布后，使用明确版本和历史快照单独启用 Paper 执行。');
  const command = useRef<AbortController | null>(null);
  const capabilities = useTaskPolling('paper-capabilities', getPaperCapabilities, once);
  const strategies = useTaskPolling(view === 'bindings' ? 'published-strategies' : null, loadStrategies, once);
  const selected = useTaskPolling(view === 'bindings' && uuid.test(strategy) ? strategy : null, loadStrategy, once);
  const bindings = useTaskPolling(capabilities.value?.persistent && ['running','bindings'].includes(view) ? String(offset) : null, getPaperBindings, ongoing);
  const bindingId = params.get('binding');
  const signals = useTaskPolling(['running','audit'].includes(view) && bindingId && uuid.test(bindingId) ? `${bindingId}:${signalOffset}` : null, getPaperSignals, ongoing);
  const binding = useTaskPolling(bindingId && uuid.test(bindingId) && capabilities.value?.persistent ? bindingId : null, getPaperBinding, ongoing);
  const selectedBinding = binding.value;
  const valid = uuid.test(strategy) && uuid.test(snapshot) && /^[1-9]\d*$/.test(revision) && selected.value?.strategy.state === 'ACTIVE'
    && selected.value.strategy.revisions.some((item) => item.revision === Number(revision) && item.state === 'PUBLISHED' && item.compiler_version === 'python_strategy.v3');
  useEffect(() => () => command.current?.abort(), []);
  useEffect(() => {
    if (!revision && selected.value?.strategy.current_revision) setRevision(String(selected.value.strategy.current_revision));
  }, [revision, selected.value]);

  const selectBinding = (id: string) => {
    setSignalOffset(0);
    setParams((current) => { const next = new URLSearchParams(current); next.set('binding', id); next.delete('signal'); return next; });
  };
  const execute = async (action: (signal: AbortSignal) => Promise<{ binding: PaperBinding }>) => {
    if (busy) return;
    command.current?.abort(); const controller = new AbortController(); command.current = controller; setBusy(true);
    try {
      const result = await action(controller.signal);
      if (!controller.signal.aborted) {
        selectBinding(result.binding.binding_id); bindings.refresh(); binding.refresh();
        setNotice(result.binding.state === 'ACTIVE' ? '固定版本已启用。只处理批准时点之后的闭合行情。' : '已暂停新策略委托。已受理订单继续按原规则管理。');
      }
    } catch (error) { if (!controller.signal.aborted) setNotice(error instanceof Error ? error.message : '操作失败'); }
    finally { if (!controller.signal.aborted) setBusy(false); }
  };

  return <>
    {capabilities.error && <p role="alert" className="research-error">{capabilities.error}</p>}
    <p role="status" data-testid="paper-command-notice">{notice}</p>
    {view === 'bindings' && <section className="research-panel"><header><h3>固定策略的 Paper 执行</h3><Link to="/runtime">查看服务与队列状态</Link></header>
      <p>沪市普通主板日频 · 现金长仓 · Paper 默认账户。目标管理整个账户的该标的仓位，包含手工持仓和待成交量；一个账户同时启用一个策略。</p>
      {capabilities.value && !capabilities.value.enabled && <p>自动执行未启用。需要持久化策略、交易和研究后端及明确开关；已有绑定仍可查看和暂停。</p>}
      <fieldset className="research-form" disabled={busy}>
        <label>选择已发布策略<select value={strategy} onChange={(event) => { setStrategy(event.target.value); setRevision(''); setSnapshot(''); }}><option value="">请选择策略</option>
          {strategies.value?.strategies.filter((item) => item.current_revision !== null).map((item) => <option key={item.strategy_id} value={item.strategy_id}>{item.name} · {item.state}</option>)}
        </select></label>
        <label>执行的发布修订<select value={revision} onChange={(event) => setRevision(event.target.value)}><option value="">请选择明确修订</option>
          {selected.value?.strategy.revisions.filter((item) => item.state === 'PUBLISHED' && item.compiler_version === 'python_strategy.v3').map((item) => <option key={item.revision} value={item.revision}>r{item.revision} · {item.revision_hash.slice(0, 12)}</option>)}
        </select></label>
        <DatasetSnapshotPicker label="初始历史快照" value={snapshot} onChange={setSnapshot} disabled={busy} />
      </fieldset>
      {(strategies.error || selected.error) && <p role="alert" className="research-error">{strategies.error || selected.error}</p>}
      <div className="research-actions"><button disabled={busy || !valid || !capabilities.value?.enabled} onClick={() => void execute((signal) => enablePaper({ strategy_id: strategy, revision: Number(revision), seed_snapshot_id: snapshot }, signal))}>审批并启用 Paper</button>
        <button disabled={busy} onClick={() => { capabilities.refresh(); bindings.refresh(); strategies.refresh(); }}>刷新绑定</button></div>
    </section>}
    {['running','bindings'].includes(view) && <section className="research-panel"><h3>账户的固定绑定</h3>
      {bindings.error && <p role="alert" className="research-error">{bindings.error}</p>}
      {!capabilities.value ? <p>正在读取绑定能力…</p> : !capabilities.value.persistent ? <p>当前模式未启用持久化绑定。</p> : <>
        <div className="research-table"><table><thead><tr><th>策略 / 版本</th><th>范围</th><th>状态</th><th>开始接收新行情</th><th>操作</th></tr></thead><tbody>
          {bindings.value?.bindings.map((item) => <tr key={item.binding_id} data-testid={`paper-binding-${item.binding_id}`}><td>{item.strategy_name ?? item.strategy_id}<small>r{item.strategy_revision} · {item.binding_id}</small></td><td>{item.instrument_id}<small>{item.provider_id} · {item.timeframe}</small></td><td>{item.state}</td><td>{item.effective_from}</td><td><div className="research-actions">
            <button disabled={busy} aria-pressed={item.binding_id === bindingId} onClick={() => selectBinding(item.binding_id)}>查看信号</button>
            <button disabled={busy || item.state === 'PAUSED' && !capabilities.value?.enabled} onClick={() => void execute((signal) => changePaperState(item.binding_id, item.state === 'ACTIVE' ? 'PAUSED' : 'ACTIVE', signal))}>{item.state === 'ACTIVE' ? '暂停自动执行' : '恢复自动执行'}</button>
          </div></td></tr>)}
        </tbody></table></div>
        {bindings.value?.bindings.length === 0 && <p>暂无固定绑定。旧通道路由记录不代表自动执行已经启用。</p>}
        <div className="research-actions"><button disabled={offset === 0 || busy} onClick={() => setOffset(Math.max(0, offset - 20))}>上一页绑定</button><span>第 {offset / 20 + 1} 页 · 共 {bindings.value?.total ?? '—'} 条</span><button disabled={!bindings.value || offset + 20 >= bindings.value.total || busy} onClick={() => setOffset(offset + 20)}>下一页绑定</button></div>
      </>}
    </section>}
    {['running','audit'].includes(view) && bindingId && <section className="research-panel"><h3>绑定的处理信号</h3><p>{selectedBinding?.strategy_name ?? bindingId} · {selectedBinding ? `r${selectedBinding.strategy_revision}` : '固定版本'}</p>
      {binding.error && <p role="alert" className="research-error">{binding.error}</p>}
      {selectedBinding && <dl className="research-facts"><div><dt>策略修订摘要</dt><dd>{selectedBinding.revision_hash}</dd></div><div><dt>初始快照</dt><dd>{selectedBinding.seed_snapshot_id}</dd></div><div><dt>初始快照摘要</dt><dd>{selectedBinding.seed_snapshot_hash}</dd></div><div><dt>行情起点</dt><dd>{selectedBinding.effective_from}</dd></div></dl>}
      {signals.error && <p role="alert" className="research-error">{signals.error}</p>}
      <div className="research-table"><table><thead><tr><th>决策行情</th><th>状态 / 原因</th><th>订单</th><th>追溯</th></tr></thead><tbody>
        {signals.value?.signals.map((item) => <tr key={item.signal_id}><td>{item.open_time}<small>行情修订 {item.bar_revision}</small></td><td>{item.state}<small>{item.reason ?? '—'}</small></td><td>{item.order_id ? <Link to={{ pathname: '/paper', search: `?binding=${item.binding_id}&signal=${item.signal_id}&order=${item.order_id}` }}>查看订单</Link> : '无新委托'}</td><td><button onClick={() => setParams((current) => { const next = new URLSearchParams(current); next.set('signal', item.signal_id); return next; })}>查看信号证据</button></td></tr>)}
      </tbody></table></div>
      {signals.value?.signals.length === 0 && <p>尚无批准时点之后的处理信号。可在运行页面核对服务及行情进度。</p>}
      <div className="research-actions"><button disabled={signalOffset === 0} onClick={() => setSignalOffset(Math.max(0, signalOffset - 20))}>上一页信号</button><span>第 {signalOffset / 20 + 1} 页</span><button disabled={!signals.value || signalOffset + 20 >= signals.value.total} onClick={() => setSignalOffset(signalOffset + 20)}>下一页信号</button></div>
    </section>}
    {view === 'audit' && <PaperSignalInspector signalId={params.get('signal')} />}
  </>;
}
