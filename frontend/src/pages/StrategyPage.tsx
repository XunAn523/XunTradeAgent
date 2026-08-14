import { Archive, BadgeCheck, CircleAlert, Code2, FilePlus2, Pause, Play, RefreshCw, Save, Send, ShieldCheck, Workflow } from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import type { AssetClass } from '../services/marketApi';
import {
  bindUserStrategy,
  createUserStrategy,
  getUserStrategy,
  listUserStrategies,
  publishUserStrategy,
  saveUserStrategyDraft,
  setUserStrategyState,
  type UserStrategy,
  type UserStrategySummary,
  validateUserStrategy,
} from '../services/userStrategyApi';
import {
  listTradingConnectionAccounts,
  listTradingConnections,
  type TradingAccountBinding,
  type TradingConnection,
} from '../services/tradingApi';
import './pages.css';
import './strategy.css';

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
        instrument_ids=["EQUITY:SSE:600519"],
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
  const [strategies, setStrategies] = useState<UserStrategySummary[]>([]);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [selected, setSelected] = useState<UserStrategy | null>(null);
  const [draft, setDraft] = useState('');
  const [newName, setNewName] = useState('');
  const [channel, setChannel] = useState<Channel>('RESEARCH');
  const [connections, setConnections] = useState<TradingConnection[]>([]);
  const [accounts, setAccounts] = useState<TradingAccountBinding[]>([]);
  const [connectionId, setConnectionId] = useState('');
  const [accountBindingId, setAccountBindingId] = useState('');
  const [busy, setBusy] = useState<string | null>(null);
  const [notice, setNotice] = useState('新建策略后，在中间编码区编写受限 Python DSL；保存、校验、发布均由后端持久化并审计。');

  const activeConnection = connections.find((item) => item.connection_id === connectionId) ?? null;
  const activeAccount = accounts.find((item) => item.account_binding_id === accountBindingId) ?? null;
  const sourceScopeAssetClass = useMemo(() => definitionAssetClass(selected?.draft.canonical_definition), [selected?.draft.canonical_definition]);
  const currentRevision = selected?.current_revision ?? null;
  const activeCount = strategies.filter((item) => item.state === 'ACTIVE').length;

  const refresh = async () => {
    const [strategyResult, connectionResult] = await Promise.all([listUserStrategies(), listTradingConnections()]);
    setStrategies(strategyResult.strategies);
    setConnections(connectionResult.connections);
  };

  const loadStrategy = async (strategyId: string) => {
    setBusy('load');
    try {
      const result = await getUserStrategy(strategyId);
      setSelectedId(strategyId);
      setSelected(result.strategy);
      setDraft(result.strategy.draft.source_text);
      const currentBinding = result.strategy.bindings.find((binding) => binding.revision === result.strategy.current_revision && binding.channel === 'PAPER')
        ?? result.strategy.bindings.find((binding) => binding.revision === result.strategy.current_revision && binding.channel === 'LIVE')
        ?? null;
      setChannel(currentBinding?.channel ?? 'RESEARCH');
      setConnectionId(currentBinding?.connection_id ?? '');
      setAccountBindingId(currentBinding?.account_binding_id ?? '');
    } catch (error) {
      setNotice(errorMessage(error));
    } finally {
      setBusy(null);
    }
  };

  useEffect(() => { void refresh().catch((error) => setNotice(errorMessage(error))); }, []);

  useEffect(() => {
    let alive = true;
    setAccounts([]);
    setAccountBindingId('');
    if (!connectionId) return () => { alive = false; };
    void listTradingConnectionAccounts(connectionId)
      .then((result) => { if (alive) setAccounts(result.accounts); })
      .catch((error) => { if (alive) setNotice(errorMessage(error)); });
    return () => { alive = false; };
  }, [connectionId]);

  const create = async () => {
    if (!newName.trim()) {
      setNotice('请先填写策略名称。');
      return;
    }
    setBusy('create');
    try {
      const result = await createUserStrategy(newName.trim());
      setNewName('');
      await refresh();
      await loadStrategy(result.strategy.strategy_id);
      setNotice(`已创建 ${result.strategy.name}。现在可在编码区填写 Python 策略。`);
    } catch (error) {
      setNotice(errorMessage(error));
    } finally {
      setBusy(null);
    }
  };

  const save = async () => {
    if (!selected) return;
    setBusy('save');
    try {
      const result = await saveUserStrategyDraft(selected.strategy_id, draft);
      setSelected(result.strategy);
      setDraft(result.strategy.draft.source_text);
      await refresh();
      setNotice('草稿已保存；修改后需要重新校验。');
    } catch (error) {
      setNotice(errorMessage(error));
    } finally {
      setBusy(null);
    }
  };

  const validate = async () => {
    if (!selected) return;
    setBusy('validate');
    try {
      await saveUserStrategyDraft(selected.strategy_id, draft);
      const result = await validateUserStrategy(selected.strategy_id);
      setSelected(result.strategy);
      await refresh();
      setNotice(result.validation.valid
        ? 'Python 策略校验通过：可发布为不可变版本。'
        : `Python 策略校验未通过：${result.validation.errors.length} 个字段需要修正。`);
    } catch (error) {
      setNotice(errorMessage(error));
    } finally {
      setBusy(null);
    }
  };

  const publish = async () => {
    if (!selected) return;
    setBusy('publish');
    try {
      const result = await publishUserStrategy(selected.strategy_id);
      setSelected(result.strategy);
      await refresh();
      setNotice(`已发布 revision ${result.strategy.current_revision}；历史发布版本不可改写。`);
    } catch (error) {
      setNotice(errorMessage(error));
    } finally {
      setBusy(null);
    }
  };

  const changeState = async (state: 'ACTIVE' | 'PAUSED' | 'ARCHIVED') => {
    if (!selected) return;
    setBusy(`state:${state}`);
    try {
      const result = await setUserStrategyState(selected.strategy_id, state);
      setSelected(result.strategy);
      await refresh();
      setNotice(`${result.strategy.name} 已切换为 ${state}。`);
    } catch (error) {
      setNotice(errorMessage(error));
    } finally {
      setBusy(null);
    }
  };

  const bindRoute = async () => {
    if (!selected || currentRevision === null) {
      setNotice('请先校验并发布策略版本，再绑定运行通道。');
      return;
    }
    if (channel !== 'RESEARCH' && (!activeConnection || !activeAccount)) {
      setNotice('Paper 或 Live 通道必须明确选择一个已启用的交易连接和账户。');
      return;
    }
    if (!sourceScopeAssetClass) {
      setNotice('已校验 Python 策略的 scope.asset_class 未填写或不合法，无法做路由能力预校验。');
      return;
    }
    setBusy('bind');
    try {
      const result = await bindUserStrategy(selected.strategy_id, currentRevision, {
        channel,
        connection_id: channel === 'RESEARCH' ? null : activeConnection?.connection_id ?? null,
        account_binding_id: channel === 'RESEARCH' ? null : activeAccount?.account_binding_id ?? null,
        asset_class: sourceScopeAssetClass,
      });
      setSelected(result.strategy);
      await refresh();
      setNotice(channel === 'RESEARCH'
        ? '研究通道已绑定：仅产生审计信号，不会下单。'
        : `路由预校验通过：${String(result.route_preview.broker_id)}。`);
    } catch (error) {
      setNotice(errorMessage(error));
    } finally {
      setBusy(null);
    }
  };

  return <section className="page page--scroll strategy-page strategy-authoring-page">
    <header className="page-header strategy-authoring-header">
      <div><span className="eyebrow">USER AUTHORED PYTHON STRATEGIES · AUDITABLE ROUTING</span><h2>自动化策略</h2><p>策略由用户使用受限 Python DSL 编写。发布版本不可改写；执行连接和账户必须显式选择，交易终端与策略共用同一 Broker Adapter Factory。</p></div>
      <div className="strategy-authoring-header__status"><span className="status-chip status-chip--success">{activeCount} ACTIVE</span><span className="status-chip">{strategies.length} STRATEGIES</span><button className="toolbar-button" type="button" onClick={() => void refresh()} disabled={busy !== null}><RefreshCw size={14} /> 同步</button></div>
    </header>

    <section className="strategy-authoring-create">
      <label><span>策略名称</span><input value={newName} onChange={(event) => setNewName(event.target.value)} placeholder="例如：沪深 300 趋势跟随" /></label>
      <button className="primary-button" type="button" disabled={busy !== null || !newName.trim()} onClick={() => void create()}>{busy === 'create' ? <RefreshCw className="is-spinning" size={15} /> : <FilePlus2 size={15} />} 新建空白策略</button>
      <span><ShieldCheck size={14} /> 不会自动生成或自动部署策略</span>
    </section>

    <section className="strategy-authoring-layout">
      <aside className="strategy-registry strategy-authoring-registry">
        <header className="strategy-registry__title"><span>策略登记簿</span><small>{strategies.length} 条</small></header>
        <div className="strategy-registry__list">{strategies.map((item) => <button key={item.strategy_id} type="button" className={`strategy-list-item${selectedId === item.strategy_id ? ' is-selected' : ''}`} onClick={() => void loadStrategy(item.strategy_id)}><span className="strategy-list-item__icon"><Workflow size={15} /></span><span><small>{item.strategy_id.slice(0, 12)}</small><strong>{item.name}</strong><em>{item.state} · {item.current_revision === null ? '未发布' : `rev ${item.current_revision}`} · {item.draft_validation_state}</em></span></button>)}{!strategies.length && <p className="strategy-registry__empty">尚无用户策略。新建后由你填写规则代码。</p>}</div>
      </aside>

      {selected ? <main className="strategy-authoring-main">
        <header className="strategy-authoring-main__header"><div><span className="eyebrow">{selected.strategy_id} · {selected.state}</span><h3>{selected.name}</h3><small>草稿状态：{selected.draft.validation_state} · 源码：{selected.draft.source_format} · 更新时间：{formatMoment(selected.draft.updated_at)}</small></div><div className="strategy-authoring-main__actions"><button className="toolbar-button" type="button" onClick={() => void save()} disabled={busy !== null}><Save size={14} /> 保存</button><button className="secondary-button" type="button" onClick={() => void validate()} disabled={busy !== null}><BadgeCheck size={14} /> 校验</button><button className="primary-button" type="button" onClick={() => void publish()} disabled={busy !== null || selected.draft.validation_state !== 'VALIDATED' || selected.draft.source_format !== 'PYTHON'}><Send size={14} /> 发布版本</button></div></header>
        <section className="strategy-authoring-editor"><header><span><Code2 size={15} /> Python 策略编码区</span><small>使用 Python DSL；后端只解析 AST，不导入、不执行任意 Python 代码。</small></header><textarea className="strategy-authoring-editor__python" value={draft} onChange={(event) => setDraft(event.target.value)} spellCheck={false} placeholder={pythonStrategyPlaceholder} aria-label="Python 策略代码" /></section>
        <section className="strategy-authoring-validation"><header><span>Python 编译与校验结果</span><code>{selected.draft.validation_hash ?? '未校验'}</code></header>{selected.draft.validation_errors.length ? <ul>{selected.draft.validation_errors.map((issue, index) => <li key={`${issue.path}-${index}`}><code>{issue.path}</code><span>{issue.message}</span></li>)}</ul> : <p>{selected.draft.validation_state === 'VALIDATED' ? 'Python DSL 静态校验通过。发布时将冻结 canonical definition 与哈希。' : '保存后点击“校验”，查看字段级错误。'}</p>}</section>
      </main> : <main className="strategy-detail strategy-detail--empty"><Workflow size={28} /><strong>选择或新建一条策略</strong><span>策略页面只展示用户编写的 Python 策略；因子推导策略和回测数据仍保留在各自页面。</span></main>}

      <aside className="strategy-authoring-route">
        <header><span>运行与交易路由</span><small>必须显式绑定</small></header>
        <label><span>运行通道</span><select value={channel} onChange={(event) => setChannel(event.target.value as Channel)} disabled={!selected}><option value="RESEARCH">RESEARCH · 只产出信号</option><option value="PAPER">PAPER · 模拟交易</option><option value="LIVE">LIVE · 实盘（需连接）</option></select></label>
        {channel !== 'RESEARCH' && <><label><span>交易连接</span><select value={connectionId} onChange={(event) => setConnectionId(event.target.value)} disabled={!selected}><option value="">选择交易连接</option>{connections.map((connection) => <option key={connection.connection_id} value={connection.connection_id} disabled={connection.state !== 'ENABLED'}>{connection.display_name} · {connection.execution_mode} · {connection.state}</option>)}</select></label><label><span>交易账户</span><select value={accountBindingId} onChange={(event) => setAccountBindingId(event.target.value)} disabled={!connectionId}><option value="">选择交易账户</option>{accounts.map((account) => <option key={account.account_binding_id} value={account.account_binding_id} disabled={account.state !== 'ENABLED'}>{account.account_alias} · {account.state}</option>)}</select></label></>}
        <div className="strategy-authoring-route__scope"><span>策略市场范围</span><strong>{sourceScopeAssetClass ?? '校验 Python scope.asset_class 后显示'}</strong><small>{activeConnection ? `${activeConnection.display_name} · ${activeAccount?.account_alias ?? '请选择账户'}` : '未选择交易连接'}</small></div>
        <button className="primary-button" type="button" onClick={() => void bindRoute()} disabled={!selected || currentRevision === null || busy !== null || (channel !== 'RESEARCH' && (!activeConnection || !activeAccount))}>{busy === 'bind' ? <RefreshCw className="is-spinning" size={14} /> : <ShieldCheck size={14} />} 校验并绑定当前版本</button>
        <div className="strategy-authoring-route__bindings"><span>当前版本绑定</span>{selected?.bindings.filter((binding) => binding.revision === currentRevision).map((binding) => <p key={binding.binding_id}><strong>{binding.channel}</strong><code>{binding.state}</code><small>{binding.connection_id ?? '无券商路由'}</small></p>)}{!selected?.bindings.some((binding) => binding.revision === currentRevision) && <p className="is-empty">尚未绑定运行通道。</p>}</div>
        {selected && <div className="strategy-authoring-route__states">{selected.state === 'ACTIVE' ? <button className="toolbar-button" type="button" onClick={() => void changeState('PAUSED')} disabled={busy !== null}><Pause size={14} /> 暂停</button> : selected.current_revision !== null ? <button className="toolbar-button" type="button" onClick={() => void changeState('ACTIVE')} disabled={busy !== null}><Play size={14} /> 启用</button> : null}<button className="toolbar-button" type="button" onClick={() => void changeState('ARCHIVED')} disabled={busy !== null || selected.state === 'ARCHIVED'}><Archive size={14} /> 归档</button></div>}
      </aside>
    </section>
    <p className="factor-mining-notice"><CircleAlert size={14} /> {notice}</p>
  </section>;
}
