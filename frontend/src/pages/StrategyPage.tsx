import { Archive, BadgeCheck, CircleAlert, Code2, FilePlus2, Pause, Play, RefreshCw, Save, Send, ShieldCheck, Workflow } from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import type { AssetClass } from '../services/marketApi';
import {
  bindUserStrategy,
  publishUserStrategy,
  saveUserStrategyDraft,
  setUserStrategyState,
  validateUserStrategy,
} from '../services/userStrategyApi';
import {
  listTradingConnectionAccounts,
  listTradingConnections,
  type TradingAccountBinding,
  type TradingConnection,
} from '../services/tradingApi';
import { useRequestScope } from '../hooks/useRequestScope';
import { useUserStrategyDraft } from '../hooks/useUserStrategyDraft';
import UserStrategyEvaluationPanel from '../components/strategy/UserStrategyEvaluationPanel';
import { Link, useSearchParams } from 'react-router-dom';

type Channel = 'RESEARCH' | 'PAPER' | 'LIVE';
const assetClasses: AssetClass[] = ['EQUITY', 'FUND', 'INDEX', 'BOND', 'FUTURE', 'OPTION', 'FX_SPOT', 'FX_FORWARD', 'CFD', 'COMMODITY'];

function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : '请求失败，请稍后重试。';
}

function formatMoment(value: string) {
  const date = new Date(value);
  return Number.isNaN(date.valueOf()) ? value : date.toLocaleString('zh-CN', { hour12: false });
}

function definitionAssetClass(definition: Record<string, unknown> | null | undefined): AssetClass | null {
  const scope = definition?.scope;
  if (!scope || typeof scope !== 'object') return null;
  const asset = (scope as { asset_class?: unknown }).asset_class;
  return typeof asset === 'string' && assetClasses.includes(asset as AssetClass) ? asset as AssetClass : null;
}

const pythonStrategyPlaceholder = `from xuntradeagent.strategy import Strategy, Scope, Rules, Portfolio, OrderTemplate, Routing

strategy = Strategy(
    schema_version="python_strategy.v1",
    name="your strategy name",
    scope=Scope(
        instrument_ids=["EQUITY:CN.SSE:600519"],
        asset_class="EQUITY",
        timeframe="1d",
        trigger="ON_CLOSED_BAR",
        data_profile_id="approved-data-profile-id",
    ),
    inputs={"fast": 6, "slow": 20},
    rules=Rules(
        entry_long=lambda ctx: ctx.close > ctx.ema(20),
        exit_long=lambda ctx: ctx.close < ctx.ema(20),
        entry_short=False,
        exit_short=False,
    ),
    portfolio=Portfolio(target_exposure=0.2, allow_short=False),
    order_template=OrderTemplate(order_type="MARKET", time_in_force="DAY", stop_loss_price=None, take_profit_price=None),
    routing=Routing(execution_scope="RESEARCH", connection_id=None, account_binding_id=None),
)`;

export default function StrategyPage() {
  const [params, setParams] = useSearchParams();
  const [creating, setCreating] = useState(false);
  const view = params.get('view') ?? 'edit';
  const requestedStrategy = params.get('strategy');
  const requests = useRequestScope();
  const [newName, setNewName] = useState('');
  const [channel, setChannel] = useState<Channel>('RESEARCH');
  const [connections, setConnections] = useState<TradingConnection[]>([]);
  const [accountResult, setAccountResult] = useState<{ connection: string; accounts: TradingAccountBinding[] }>({ connection: '', accounts: [] });
  const [connectionId, setConnectionId] = useState('');
  const [accountBindingId, setAccountBindingId] = useState('');
  const { strategies, selectedId, selected, draft, setDraft, busy, notice, setNotice, loadStrategy, create: createDraft, mutate, isDirty } = useUserStrategyDraft((strategy) => {
    requests.cancel('accounts');
    const binding = strategy?.bindings.find((item) => item.revision === strategy.current_revision && item.channel === 'PAPER')
      ?? strategy?.bindings.find((item) => item.revision === strategy.current_revision && item.channel === 'LIVE');
    setChannel(binding?.channel ?? 'RESEARCH'); setConnectionId(binding?.connection_id ?? '');
    setAccountBindingId(binding?.account_binding_id ?? '');
  });
  useEffect(() => {
    if (requestedStrategy && requestedStrategy !== selectedId) void loadStrategy(requestedStrategy);
  }, [requestedStrategy]);
  useEffect(() => {
    if (selectedId && params.get('strategy') !== selectedId) setParams(current => { const next = new URLSearchParams(current); next.set('strategy', selectedId); return next; }, { replace: true });
  }, [selectedId]);
  useEffect(() => {
    if (!isDirty) return;
    const unload = (event: BeforeUnloadEvent) => { event.preventDefault(); event.returnValue = ''; };
    const navigate = (event: MouseEvent) => {
      const link = (event.target as HTMLElement).closest('a');
      if (link?.href && new URL(link.href).pathname !== location.pathname && !window.confirm('当前有未保存的策略编辑，确认离开？')) { event.preventDefault(); event.stopPropagation(); }
    };
    window.addEventListener('beforeunload', unload); document.addEventListener('click', navigate, true);
    return () => { window.removeEventListener('beforeunload', unload); document.removeEventListener('click', navigate, true); };
  }, [isDirty]);
  const selectStrategy = (id: string) => {
    if (isDirty && !window.confirm('当前有未保存的策略编辑，确认切换？')) return;
    if (id === selectedId) void loadStrategy(id);
    setParams(current => { const next = new URLSearchParams(current); next.set('strategy', id); next.set('view', 'edit'); return next; });
  };
  const selectView = (nextView: string) => setParams(current => { const next = new URLSearchParams(current); next.set('view', nextView); return next; });
  const accounts = accountResult.connection === connectionId ? accountResult.accounts : [];
  const activeConnection = connections.find((item) => item.connection_id === connectionId) ?? null;
  const activeAccount = accounts.find((item) => item.account_binding_id === accountBindingId) ?? null;
  const sourceScopeAssetClass = useMemo(() => definitionAssetClass(selected?.draft.canonical_definition), [selected?.draft.canonical_definition]);
  const currentRevision = selected?.current_revision ?? null;

  useEffect(() => {
    if (view !== 'route') return;
    const request = requests.begin('connections');
    void listTradingConnections(request.signal)
      .then((result) => { if (request.current()) setConnections(result.connections); })
      .catch((error) => { if (request.current()) setNotice(errorMessage(error)); });
    return () => requests.cancel('connections');
  }, [view, requests, setNotice]);

  useEffect(() => {
    if (view !== 'route' || !connectionId) { setAccountResult({ connection: '', accounts: [] }); return; }
    const request = requests.begin('accounts');
    void listTradingConnectionAccounts(connectionId, request.signal)
      .then((result) => {
        if (!request.current()) return;
        setAccountResult({ connection: connectionId, accounts: result.accounts });
        setAccountBindingId((current) => result.accounts.some((item) => item.account_binding_id === current) ? current : '');
      })
      .catch((error) => { if (request.current()) setNotice(errorMessage(error)); });
    return () => requests.cancel('accounts');
  }, [view, connectionId, requests, setNotice]);

  const create = async () => {
    const submittedName = newName;
    if (isDirty && !window.confirm('当前有未保存的策略编辑，确认新建？')) return;
    if (await createDraft(submittedName)) { setNewName((current) => current === submittedName ? '' : current); setCreating(false); selectView('edit'); }
  };
  const save = () => mutate('save', async ({ strategy, source, signal }) => ({
    ...await saveUserStrategyDraft(strategy.strategy_id, source, signal), message: '草稿已保存；修改后需要重新校验。',
  }));
  const validate = () => mutate('validate', async ({ strategy, source, signal, hasNewEdits }) => {
    const saved = await saveUserStrategyDraft(strategy.strategy_id, source, signal);
    if (hasNewEdits()) return { ...saved, message: '请求中的草稿已保存；当前编辑变化，尚未校验。' };
    const result = await validateUserStrategy(strategy.strategy_id, signal);
    return { strategy: result.strategy, message: result.validation.valid
      ? 'Python 策略校验通过：可发布为不可变版本。'
      : `Python 策略校验未通过：${result.validation.errors.length} 个字段需要修正。` };
  });
  const publish = () => {
    if (isDirty) { setNotice('当前编辑尚未保存并校验，不能发布。'); return; }
    return mutate('publish', async ({ strategy, signal }) => {
      const result = await publishUserStrategy(strategy.strategy_id, signal);
      return { ...result, message: `已发布 revision ${result.strategy.current_revision}；历史发布版本不可改写。` };
    });
  };
  const changeState = (state: 'ACTIVE' | 'PAUSED' | 'ARCHIVED') => mutate(`state:${state}`, async ({ strategy, signal }) => {
    const result = await setUserStrategyState(strategy.strategy_id, state, signal);
    return { ...result, message: `${result.strategy.name} 已切换为 ${state}。` };
  });
  const bindRoute = () => {
    if (!selected || currentRevision === null) { setNotice('请先校验并发布策略版本，再绑定运行通道。'); return; }
    if (channel !== 'RESEARCH' && (!activeConnection || !activeAccount)) { setNotice('Paper 或 Live 通道必须明确选择一个已启用的交易连接和账户。'); return; }
    if (!sourceScopeAssetClass) { setNotice('已校验 Python 策略的 scope.asset_class 未填写或不合法，无法做路由能力预校验。'); return; }
    return mutate('bind', async ({ strategy, signal }) => {
      const result = await bindUserStrategy(strategy.strategy_id, currentRevision, {
        channel, connection_id: channel === 'RESEARCH' ? null : activeConnection?.connection_id ?? null,
        account_binding_id: channel === 'RESEARCH' ? null : activeAccount?.account_binding_id ?? null, asset_class: sourceScopeAssetClass,
      }, signal);
      return { ...result, message: channel === 'RESEARCH' ? '研究通道已绑定：仅产生审计信号，不会下单。' : `路由预校验通过：${String(result.route_preview.broker_id)}。` };
    });
  };

  return <section className="page page--scroll strategy-page strategy-authoring-page">
    <header className="route-title"><h2>自动化策略</h2></header>

    <button type="button" className="primary-button" onClick={() => setCreating(current => !current)}>新建策略</button>
    {creating && <section className="strategy-authoring-create">
      <label><span>策略名称</span><input value={newName} onChange={(event) => setNewName(event.target.value)} placeholder="例如：沪深 300 趋势跟随" /></label>
      <button className="primary-button" type="button" disabled={busy !== null || !newName.trim()} onClick={() => void create()}>{busy === 'create' ? <RefreshCw className="is-spinning" size={15} /> : <FilePlus2 size={15} />} 新建空白策略</button>
      <span><ShieldCheck size={14} /> 不会自动生成或自动部署策略</span>
    </section>}

    <section className={`strategy-authoring-layout ${selected ? 'strategy-authoring-layout--focused' : 'strategy-authoring-layout--list'}`}>
      <aside className="strategy-registry strategy-authoring-registry">
        <header className="strategy-registry__title"><span>策略登记簿</span><small>{strategies.length} 条</small></header>
        <div className="strategy-registry__list">{strategies.map((item) => <button key={item.strategy_id} type="button" className={`strategy-list-item${selectedId === item.strategy_id ? ' is-selected' : ''}`} onClick={() => selectStrategy(item.strategy_id)}><span className="strategy-list-item__icon"><Workflow size={15} /></span><span><small>{item.strategy_id.slice(0, 12)}</small><strong>{item.name}</strong><em>{item.state} · {item.current_revision === null ? '未发布' : `rev ${item.current_revision}`} · {item.draft_validation_state}</em></span></button>)}{!strategies.length && <p className="strategy-registry__empty">尚无用户策略。新建后由你填写规则代码。</p>}</div>
      </aside>

      {selected ? <main className="strategy-authoring-main">
        <header className="strategy-authoring-main__header"><div><span className="eyebrow">{selected.strategy_id} · {selected.state}</span><h3>{selected.name}</h3><small>草稿状态：{isDirty ? '本地未保存' : selected.draft.validation_state} · 源码：{selected.draft.source_format} · 更新时间：{formatMoment(selected.draft.updated_at)}</small></div><div className="strategy-authoring-main__actions"><button className="toolbar-button" type="button" onClick={() => void save()} disabled={busy !== null}><Save size={14} /> 保存</button><button className="secondary-button" type="button" onClick={() => void validate()} disabled={busy !== null}><BadgeCheck size={14} /> 校验</button><button className="primary-button" type="button" onClick={() => void publish()} disabled={busy !== null || isDirty || selected.draft.validation_state !== 'VALIDATED' || selected.draft.source_format !== 'PYTHON'}><Send size={14} /> 发布版本</button></div></header>
        <nav className="research-actions" aria-label="策略视图">{[['edit', '编辑'], ['versions', '版本与回测'], ['evaluate', '单次评估'], ['route', '运行通道']].map(([id, label]) => <button type="button" key={id} aria-pressed={view === id} onClick={() => selectView(id)}>{label}</button>)}</nav>
        {view === 'edit' && <>
        <section className="strategy-authoring-editor"><header><span><Code2 size={15} /> Python 策略编码区</span><small>使用 Python DSL；后端只解析 AST，不导入、不执行任意 Python 代码。</small></header><textarea className="strategy-authoring-editor__python" value={draft} onChange={(event) => setDraft(event.target.value)} spellCheck={false} placeholder={pythonStrategyPlaceholder} aria-label="Python 策略代码" /></section>
        {isDirty && <p role="status">当前编辑尚未保存和校验；下方编译结果对应上次保存的草稿。</p>}
        <section className="strategy-authoring-validation"><header><span>Python 编译与校验结果</span><code>{selected.draft.validation_hash ?? '未校验'}</code></header>{selected.draft.validation_errors.length ? <ul>{selected.draft.validation_errors.map((issue, index) => <li key={`${issue.path}-${index}`}><code>{issue.path}</code><span>{issue.message}</span></li>)}</ul> : <p>{selected.draft.validation_state === 'VALIDATED' ? 'Python DSL 静态校验通过。发布时将冻结 canonical definition 与哈希。' : '保存后点击“校验”，查看字段级错误。'}</p>}</section>
        </>}
        {view === 'evaluate' && <UserStrategyEvaluationPanel key={selected.strategy_id} strategy={selected} />}
        {view === 'versions' && <section className="research-panel"><h3>已发布固定版本</h3>{selected.revisions.map(item => <article key={item.revision}><h4>r{item.revision} · {item.state}</h4><p>{formatMoment(item.created_at)}</p><details><summary>版本证明与代码</summary><p>{item.revision_hash}</p><pre>{item.source_text}</pre></details><div className="research-actions"><Link to={`/backtests?view=new&mode=strategy&resource=${selected.strategy_id}&revision=${item.revision}`}>回测 r{item.revision}</Link><Link to={`/paper?view=bindings&strategy=${selected.strategy_id}&revision=${item.revision}`}>用于 Paper r{item.revision}</Link></div></article>)}{!selected.revisions.length && <p>尚无发布版本，请先保存并校验。</p>}</section>}
      {view === 'route' && <aside className="strategy-authoring-route">
        <header><span>运行与交易路由</span><small>必须显式绑定</small></header>
        {selected && <p>通道预览与自动执行分别启用。<Link to={`/paper?strategy=${selected.strategy_id}&revision=${currentRevision ?? ''}`}>管理 Paper 自动执行</Link></p>}
        <label><span>运行通道</span><select value={channel} onChange={(event) => setChannel(event.target.value as Channel)} disabled={!selected || busy !== null}><option value="RESEARCH">RESEARCH · 只产出信号</option><option value="PAPER">PAPER · 模拟交易</option><option value="LIVE">LIVE · 实盘（需连接）</option></select></label>
        {channel !== 'RESEARCH' && <><label><span>交易连接</span><select value={connectionId} onChange={(event) => { requests.cancel('accounts'); setAccountBindingId(''); setConnectionId(event.target.value); }} disabled={!selected || busy !== null}><option value="">选择交易连接</option>{connections.map((connection) => <option key={connection.connection_id} value={connection.connection_id} disabled={connection.state !== 'ENABLED'}>{connection.display_name} · {connection.execution_mode} · {connection.state}</option>)}</select></label><label><span>交易账户</span><select value={accountBindingId} onChange={(event) => setAccountBindingId(event.target.value)} disabled={!connectionId || busy !== null}><option value="">选择交易账户</option>{accounts.map((account) => <option key={account.account_binding_id} value={account.account_binding_id} disabled={account.state !== 'ENABLED'}>{account.account_alias} · {account.state}</option>)}</select></label></>}
        <div className="strategy-authoring-route__scope"><span>策略市场范围</span><strong>{sourceScopeAssetClass ?? '校验 Python scope.asset_class 后显示'}</strong><small>{activeConnection ? `${activeConnection.display_name} · ${activeAccount?.account_alias ?? '请选择账户'}` : '未选择交易连接'}</small></div>
        <button className="primary-button" type="button" onClick={() => void bindRoute()} disabled={!selected || currentRevision === null || busy !== null || (channel !== 'RESEARCH' && (!activeConnection || !activeAccount))}>{busy === 'bind' ? <RefreshCw className="is-spinning" size={14} /> : <ShieldCheck size={14} />} 校验并绑定当前版本</button>
        <div className="strategy-authoring-route__bindings"><span>当前版本绑定</span>{selected?.bindings.filter((binding) => binding.revision === currentRevision).map((binding) => <p key={binding.binding_id}><strong>{binding.channel}</strong><code>{binding.state}</code><small>{binding.connection_id ?? '无券商路由'}</small></p>)}{!selected?.bindings.some((binding) => binding.revision === currentRevision) && <p className="is-empty">尚未绑定运行通道。</p>}</div>
        {selected && <div className="strategy-authoring-route__states">{selected.state === 'ACTIVE' ? <button className="toolbar-button" type="button" onClick={() => void changeState('PAUSED')} disabled={busy !== null}><Pause size={14} /> 暂停</button> : selected.current_revision !== null ? <button className="toolbar-button" type="button" onClick={() => void changeState('ACTIVE')} disabled={busy !== null}><Play size={14} /> 启用</button> : null}<button className="toolbar-button" type="button" onClick={() => void changeState('ARCHIVED')} disabled={busy !== null || selected.state === 'ARCHIVED'}><Archive size={14} /> 归档</button></div>}
      </aside>}
      </main> : null}
    </section>
    <p className="factor-mining-notice"><CircleAlert size={14} /> {notice}</p>
  </section>;
}
