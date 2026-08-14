import { Archive, BadgeCheck, CircleAlert, Clock3, CopyPlus, Pause, Play, RefreshCw, ShieldCheck, SlidersHorizontal, Workflow } from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import {
  createStrategy,
  createStrategyRevision,
  evaluateStrategy,
  listFactors,
  listStrategies,
  setStrategyState,
  type Factor,
  type Strategy,
} from '../services/mvpApi';
import './pages.css';
import './strategy.css';

const asOptionalPrice = (value: string) => {
  if (!value.trim()) return null;
  const number = Number(value);
  return Number.isFinite(number) && number > 0 ? number : Number.NaN;
};
const asExposure = (value: string) => {
  const number = Number(value);
  return Number.isFinite(number) && number > 0 && number <= 1 ? number : Number.NaN;
};
const formatMoment = (value: string | null) => value ? new Date(value).toLocaleString('zh-CN', { hour12: false }) : '尚未运行';
const strategyTone = (state: Strategy['state']) => state === 'ACTIVE' ? 'status-chip--success' : state === 'PAUSED' ? 'status-chip--warning' : '';

export default function StrategyPage() {
  const [factors, setFactors] = useState<Factor[]>([]);
  const [strategies, setStrategies] = useState<Strategy[]>([]);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [factorId, setFactorId] = useState('');
  const [name, setName] = useState('');
  const [exposure, setExposure] = useState('1');
  const [stopLoss, setStopLoss] = useState('');
  const [takeProfit, setTakeProfit] = useState('');
  const [timeInForce, setTimeInForce] = useState<'DAY' | 'GTC'>('DAY');
  const [revisionFactorId, setRevisionFactorId] = useState('');
  const [revisionExposure, setRevisionExposure] = useState('1');
  const [revisionStopLoss, setRevisionStopLoss] = useState('');
  const [revisionTakeProfit, setRevisionTakeProfit] = useState('');
  const [revisionTimeInForce, setRevisionTimeInForce] = useState<'DAY' | 'GTC'>('DAY');
  const [revisionNote, setRevisionNote] = useState('');
  const [busyAction, setBusyAction] = useState<string | null>(null);
  const [notice, setNotice] = useState('从已发布因子创建策略 revision；策略信号只在已闭合 K 线上生成，默认仅研究用途。');
  const navigate = useNavigate();

  const publishedFactors = useMemo(() => factors.filter((item) => item.state === 'PUBLISHED'), [factors]);
  const selected = strategies.find((item) => item.strategy_id === selectedId) ?? strategies[0] ?? null;
  const activeCount = strategies.filter((item) => item.state === 'ACTIVE').length;

  const refresh = async () => {
    const [factorResult, strategyResult] = await Promise.all([listFactors(), listStrategies()]);
    const published = factorResult.factors.filter((item) => item.state === 'PUBLISHED');
    setFactors(factorResult.factors);
    setStrategies(strategyResult.strategies);
    setSelectedId((current) => current && strategyResult.strategies.some((item) => item.strategy_id === current)
      ? current
      : strategyResult.strategies[0]?.strategy_id ?? null);
    if (!factorId && published.length === 1) setFactorId(published[0].factor_id);
  };

  useEffect(() => { void refresh().catch((error: Error) => setNotice(error.message)); }, []);
  useEffect(() => {
    if (!selected?.risk_rules) return;
    setRevisionFactorId(selected.factor_id);
    setRevisionExposure(String(selected.risk_rules.max_target_exposure));
    setRevisionStopLoss(selected.risk_rules.stop_loss_price ?? '');
    setRevisionTakeProfit(selected.risk_rules.take_profit_price ?? '');
    setRevisionTimeInForce(selected.risk_rules.time_in_force);
    setRevisionNote('');
  }, [selected?.strategy_id, selected?.revision]);

  const riskPayload = (value: string, stop: string, take: string, tif: 'DAY' | 'GTC') => {
    const maxTargetExposure = asExposure(value);
    const stopLossPrice = asOptionalPrice(stop);
    const takeProfitPrice = asOptionalPrice(take);
    if (!Number.isFinite(maxTargetExposure) || Number.isNaN(stopLossPrice) || Number.isNaN(takeProfitPrice)) {
      throw new Error('最大目标暴露必须在 0 到 1 之间；止损、止盈如填写则必须为正数。');
    }
    return { max_target_exposure: maxTargetExposure, stop_loss_price: stopLossPrice, take_profit_price: takeProfitPrice, time_in_force: tif };
  };

  const create = async () => {
    if (!factorId) return;
    try {
      setBusyAction('create');
      const result = await createStrategy({ factor_id: factorId, name, ...riskPayload(exposure, stopLoss, takeProfit, timeInForce) });
      setNotice(`已创建 ${result.strategy.name} rev ${result.strategy.revision}；已检查最新已闭合 K 线。`);
      setName('');
      await refresh();
      setSelectedId(result.strategy.strategy_id);
    } catch (error) {
      setNotice(error instanceof Error ? error.message : '创建策略失败');
    } finally { setBusyAction(null); }
  };

  const changeState = async (state: 'ACTIVE' | 'PAUSED' | 'ARCHIVED') => {
    if (!selected) return;
    try {
      setBusyAction(`state:${state}`);
      const result = await setStrategyState(selected.strategy_id, state);
      setStrategies((current) => current.map((item) => item.strategy_id === result.strategy.strategy_id ? result.strategy : item));
      setNotice(`${result.strategy.name} 已切换为 ${state}。`);
    } catch (error) { setNotice(error instanceof Error ? error.message : '策略状态更新失败'); }
    finally { setBusyAction(null); }
  };

  const evaluate = async () => {
    if (!selected) return;
    try {
      setBusyAction('evaluate');
      const result = await evaluateStrategy(selected.strategy_id);
      if (result.state === 'PENDING') setNotice(result.message ?? '行情快照正在准备，稍后可再次检查。');
      else if (result.strategy) {
        setStrategies((current) => current.map((item) => item.strategy_id === result.strategy!.strategy_id ? result.strategy! : item));
        setNotice(`已检查 ${result.strategy.name} 的最新已闭合 K 线；信号记录已持久化。`);
      }
    } catch (error) { setNotice(error instanceof Error ? error.message : '策略增量检查失败'); }
    finally { setBusyAction(null); }
  };

  const createRevision = async () => {
    if (!selected || !revisionFactorId) return;
    try {
      setBusyAction('revision');
      const result = await createStrategyRevision(selected.strategy_id, {
        factor_id: revisionFactorId,
        ...riskPayload(revisionExposure, revisionStopLoss, revisionTakeProfit, revisionTimeInForce),
        revision_note: revisionNote,
      });
      setStrategies((current) => current.map((item) => item.strategy_id === result.strategy.strategy_id ? result.strategy : item));
      setNotice(`已发布 ${result.strategy.name} rev ${result.strategy.revision}，历史 revision 保留用于审计。`);
    } catch (error) { setNotice(error instanceof Error ? error.message : '创建策略版本失败'); }
    finally { setBusyAction(null); }
  };

  return <section className="page page--scroll strategy-page strategy-page--workbench">
    <header className="page-header strategy-workbench-header">
      <div><span className="eyebrow">STRATEGY CONTROL · CLOSED-BAR SIGNALS</span><h2>自动化策略</h2><p>策略独立于因子：规则、风险、revision 与信号均可审计。ACTIVE 只允许生成研究信号，不会自动提交外部订单。</p></div>
      <div className="strategy-workbench-header__status"><span className="status-chip status-chip--success">{activeCount} ACTIVE</span><span className="status-chip">RESEARCH ONLY</span><button className="toolbar-button" type="button" onClick={() => void refresh()} disabled={busyAction !== null}><RefreshCw size={14} /> 同步</button></div>
    </header>

    <section className="strategy-create-console" aria-label="创建策略">
      <div className="strategy-create-console__title"><Workflow size={17} /><div><strong>创建策略 revision</strong><span>止损字段始终进入信号结构，留空即为 null；止盈可选。</span></div></div>
      <label><span>已发布因子</span><select value={factorId} onChange={(event) => setFactorId(event.target.value)}><option value="">请选择因子</option>{publishedFactors.map((item) => <option key={item.factor_id} value={item.factor_id}>{item.formula} · Sharpe {(item.metrics.sharpe ?? 0).toFixed(2)}</option>)}</select></label>
      <label><span>策略名称</span><input value={name} onChange={(event) => setName(event.target.value)} placeholder="例如：600519 EMA 趋势" /></label>
      <label><span>最大目标暴露</span><input value={exposure} onChange={(event) => setExposure(event.target.value)} inputMode="decimal" placeholder="0.01–1" /></label>
      <label><span>止损价格 <small>可空</small></span><input value={stopLoss} onChange={(event) => setStopLoss(event.target.value)} inputMode="decimal" placeholder="留空 = null" /></label>
      <label><span>止盈价格 <small>可选</small></span><input value={takeProfit} onChange={(event) => setTakeProfit(event.target.value)} inputMode="decimal" placeholder="留空" /></label>
      <label><span>有效期</span><select value={timeInForce} onChange={(event) => setTimeInForce(event.target.value as 'DAY' | 'GTC')}><option value="DAY">DAY</option><option value="GTC">GTC</option></select></label>
      <button className="primary-button" type="button" disabled={!factorId || busyAction !== null} onClick={() => void create()}>{busyAction === 'create' ? <RefreshCw className="is-spinning" size={15} /> : <Play size={15} />} 创建</button>
    </section>

    <section className="strategy-workbench">
      <aside className="strategy-registry">
        <header className="strategy-registry__title"><span>策略登记簿</span><small>{strategies.length} 个 revision</small></header>
        <div className="strategy-registry__list">{strategies.map((item) => <button key={item.strategy_id} type="button" className={`strategy-list-item${selected?.strategy_id === item.strategy_id ? ' is-selected' : ''}`} onClick={() => setSelectedId(item.strategy_id)}><span className="strategy-list-item__icon"><Workflow size={15} /></span><span><small>{item.instrument_id} · {item.timeframe}</small><strong>{item.name}</strong><em>{item.state} · rev {item.revision}</em></span></button>)}{!strategies.length && <p className="strategy-registry__empty">尚无策略。先发布因子，再创建首个策略 revision。</p>}</div>
      </aside>

      {selected?.risk_rules && selected.snapshot_hash ? <main className="strategy-detail strategy-detail--workbench">
        <header className="strategy-detail__header"><div><span className="eyebrow">{selected.strategy_id} · REV {selected.revision}</span><h3>{selected.name}<small>{selected.state}</small></h3><p>{selected.instrument_id} · {selected.provider_id} · {selected.timeframe} · 快照 {selected.snapshot_hash.slice(0, 12)}</p></div><div className="strategy-detail__meta"><span><Clock3 size={13} /> 最近检查：{formatMoment(selected.last_evaluated_at)}</span><span className={`status-chip ${strategyTone(selected.state)}`}>{selected.deployment_channel}</span></div></header>
        <div className="strategy-detail__facts"><div><span>关联因子</span><strong>{selected.factor_id.slice(0, 12)} · rev {selected.factor_revision}</strong></div><div><span>信号事件</span><strong>{selected.signal_count}</strong></div><div><span>最大目标暴露</span><strong>{(selected.risk_rules.max_target_exposure * 100).toFixed(1)}%</strong></div><div><span>部署边界</span><strong>RESEARCH ONLY</strong></div></div>

        <section className="strategy-signal-card"><header><span className="strategy-signal-card__schema">strategy.trade_signal.v1</span><span className={`status-chip ${selected.last_signal?.action === 'ENTER_LONG' ? 'status-chip--success' : selected.last_signal?.action === 'ENTER_SHORT' ? 'status-chip--warning' : ''}`}>{selected.last_signal?.action ?? 'WAITING'}</span></header>{selected.last_signal ? <><p>基于 <code>{selected.last_signal.bar_open_time}</code> 的已闭合 K 线生成；该信号尚未进入 Paper 或真实券商路由。</p><div className="strategy-signal-grid"><div><span>方向 / 目标暴露</span><code>{selected.last_signal.side ?? '—'} · {(selected.last_signal.target_exposure * 100).toFixed(2)}%</code></div><div><span>止损价格</span><code className={selected.last_signal.stop_loss_price === null ? 'is-null' : ''}>{selected.last_signal.stop_loss_price ?? 'null'}</code></div><div><span>止盈价格</span><code>{selected.last_signal.take_profit_price ?? '—'}</code></div><div><span>有效期 / 置信度</span><code>{new Date(selected.last_signal.expires_at).toLocaleString('zh-CN')} · {(selected.last_signal.confidence * 100).toFixed(0)}%</code></div></div><div className="strategy-protection"><ShieldCheck size={15} /> 止损字段已进入规范交易信号；null 表示该 revision 未配置价格止损，不会被遗漏。</div></> : <p>当前 revision 尚未取得可审计的已闭合 K 线信号。</p>}</section>

        <section className="strategy-detail__actions"><button className="secondary-button" type="button" onClick={() => void evaluate()} disabled={busyAction !== null || selected.state !== 'ACTIVE'}>{busyAction === 'evaluate' ? <RefreshCw className="is-spinning" size={14} /> : <RefreshCw size={14} />} 检查新 K 线</button><button className="secondary-button" type="button" onClick={() => navigate(`/backtests?mode=strategy&resource=${encodeURIComponent(selected.strategy_id)}`)}>回测此策略</button>{selected.state === 'ACTIVE' ? <button className="toolbar-button" type="button" onClick={() => void changeState('PAUSED')} disabled={busyAction !== null}><Pause size={14} /> 暂停</button> : selected.state === 'PAUSED' ? <button className="primary-button" type="button" onClick={() => void changeState('ACTIVE')} disabled={busyAction !== null}><Play size={14} /> 恢复</button> : null}<button className="toolbar-button" type="button" onClick={() => void changeState('ARCHIVED')} disabled={busyAction !== null || selected.state === 'ARCHIVED'}><Archive size={14} /> 归档</button></section>

        <section className="strategy-revision-editor"><header><span><CopyPlus size={15} /> 新建策略版本</span><small>新版本继承策略身份，规则与风险独立冻结。</small></header><div><label><span>已发布因子</span><select value={revisionFactorId} onChange={(event) => setRevisionFactorId(event.target.value)}>{publishedFactors.map((item) => <option key={item.factor_id} value={item.factor_id}>{item.formula}</option>)}</select></label><label><span>最大目标暴露</span><input value={revisionExposure} onChange={(event) => setRevisionExposure(event.target.value)} inputMode="decimal" /></label><label><span>止损价格 <small>可空</small></span><input value={revisionStopLoss} onChange={(event) => setRevisionStopLoss(event.target.value)} inputMode="decimal" placeholder="null" /></label><label><span>止盈价格</span><input value={revisionTakeProfit} onChange={(event) => setRevisionTakeProfit(event.target.value)} inputMode="decimal" /></label><label><span>有效期</span><select value={revisionTimeInForce} onChange={(event) => setRevisionTimeInForce(event.target.value as 'DAY' | 'GTC')}><option value="DAY">DAY</option><option value="GTC">GTC</option></select></label><label className="strategy-revision-editor__note"><span>版本说明</span><input value={revisionNote} onChange={(event) => setRevisionNote(event.target.value)} placeholder="例如：降低暴露上限" /></label><button className="primary-button" type="button" onClick={() => void createRevision()} disabled={!revisionFactorId || busyAction !== null}>{busyAction === 'revision' ? <RefreshCw className="is-spinning" size={14} /> : <BadgeCheck size={14} />} 发布 rev {selected.revision + 1}</button></div></section>

        <section className="strategy-signal-history"><header><span><SlidersHorizontal size={15} /> 最近信号事件</span><small>仅持久化的已闭合 K 线事件</small></header>{selected.recent_signals.length ? <div>{selected.recent_signals.map((signal) => <article key={signal.signal_id}><time>{formatMoment(signal.generated_at)}</time><strong className={signal.action === 'ENTER_LONG' ? 'is-positive' : signal.action === 'ENTER_SHORT' ? 'is-negative' : ''}>{signal.action}</strong><span>{signal.instrument_id} · {signal.timeframe}</span><code>{(signal.target_exposure * 100).toFixed(2)}%</code><code>SL {signal.stop_loss_price ?? 'null'} / TP {signal.take_profit_price ?? '—'}</code></article>)}</div> : <p>尚无信号事件。</p>}</section>
      </main> : <main className="strategy-detail strategy-detail--empty"><Workflow size={28} /><strong>{strategies.length ? '后端版本尚未同步' : '选择或创建策略'}</strong><span>{strategies.length ? '当前 API 尚未返回策略风险与信号字段。请重启后端后刷新本页；不会以旧字段伪造策略状态。' : '策略创建后会立即检查当前已闭合 K 线，并把规范信号与快照引用持久化。'}</span></main>}
    </section>
    <p className="factor-mining-notice"><CircleAlert size={14} /> {notice}</p>
  </section>;
}
