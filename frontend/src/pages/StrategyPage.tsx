import { ArrowRight, BadgeCheck, Braces, CandlestickChart, CircleAlert, Clock3, ShieldCheck, Workflow } from 'lucide-react';
import { useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { demoStrategies, type StrategyFixture } from '../demo/strategies';
import './pages.css';

function SignalContract({ strategy }: { strategy: StrategyFixture }) {
  const { signal } = strategy;
  const fields = [
    ['signal_id', signal.signalId], ['run_id', signal.runId], ['snapshot_id', signal.snapshotId], ['snapshot_hash', signal.snapshotHash],
    ['instrument_id', signal.instrumentId], ['instrument_spec_version', signal.instrumentSpecVersion], ['decision_policy_version', signal.decisionPolicyVersion], ['strategy_version', signal.strategyVersion],
    ['trade_action', signal.tradeAction], ['side / position_effect', `${signal.side} / ${signal.positionEffect}`], ['order_kind', signal.orderKind], ['entry_price', signal.entryPrice],
    ['stop_loss_price', signal.stopLossPrice ?? 'null'], ['protection_mode', signal.protectionMode], ['take_profits', signal.takeProfits.length ? signal.takeProfits.join(', ') : '[]'],
    ['risk_budget', `${signal.riskBudget.amount} ${signal.riskBudget.currency}`], ['confidence', `${signal.confidence}`], ['expires_at', signal.expiresAt], ['status', signal.status],
  ];

  return <article className="strategy-signal-card">
    <div className="panel-title"><span><Braces size={17} /> 最新 TradeSignal</span><span className="strategy-signal-card__schema">trade-signal.v1 · 非可执行</span></div>
    <p>策略只记录资产无关的交易信号；交易中台完成规格、日历、风险、审批与发布闸门校验后，才可创建账户绑定的 <code>OrderIntent</code>。</p>
    <div className="strategy-signal-grid">{fields.map(([label, value]) => <div key={label}><span>{label}</span><code className={value === 'null' ? 'is-null' : ''}>{value}</code></div>)}</div>
    <div className={`strategy-protection${signal.protectionMode === 'NO_STOP' ? ' is-no-stop' : ''}`}><ShieldCheck size={16} /><span>{signal.protectionMode === 'PRICE' ? `止损字段已携带：${signal.stopLossPrice}` : 'stop_loss_price 明确为 null：需进入 NO_STOP 无保护仓位审批路径。'}</span></div>
  </article>;
}

export default function StrategyPage() {
  const [selectedId, setSelectedId] = useState(demoStrategies[0].id);
  const navigate = useNavigate();
  const selected = demoStrategies.find((strategy) => strategy.id === selectedId) ?? demoStrategies[0];

  return <section className="page page--scroll strategy-page">
    <header className="page-header">
      <div><span className="eyebrow">AUTOMATED STRATEGIES · LOCAL REGISTRY</span><h2>自动化策略</h2><p>记录已启用策略、固定策略版本和最近触发的标准化交易信号。</p></div>
      <div className="header-status"><span className="status-chip status-chip--success"><BadgeCheck size={14} /> TradeSignal v1</span><span className="demo-tag">本地演示</span></div>
    </header>

    <div className="strategy-summary"><div><span>已登记策略</span><strong>{demoStrategies.length}</strong><small>版本化策略记录</small></div><div><span>可交易信号</span><strong>{demoStrategies.filter((strategy) => strategy.signal.status === 'tradeable').length}</strong><small>仍须交易中台校验</small></div><div><span>待审批信号</span><strong>{demoStrategies.filter((strategy) => strategy.signal.status === 'review_required').length}</strong><small>NO_STOP 或人工审阅</small></div></div>

    <div className="strategy-layout">
      <aside className="strategy-registry"><div className="strategy-registry__title"><span>策略登记簿</span><small>本地 fixture</small></div>{demoStrategies.map((strategy) => <button key={strategy.id} type="button" onClick={() => setSelectedId(strategy.id)} className={`strategy-list-item${selected.id === strategy.id ? ' is-selected' : ''}`}><span className="strategy-list-item__icon"><Workflow size={17} /></span><span><small>{strategy.version} · {strategy.assetScopes.join(' / ')}</small><strong>{strategy.name}</strong><em>{strategy.status === 'active' ? '已启用' : '待审阅'}</em></span></button>)}</aside>

      <div className="strategy-detail">
        <article className="strategy-detail__header"><div><span className="eyebrow">{selected.id}</span><h3>{selected.name} <small>{selected.version}</small></h3><p>{selected.description}</p></div><div className="strategy-detail__meta"><span><Clock3 size={14} /> {selected.lastTriggeredAt}</span><span className={`status-chip${selected.status === 'active' ? ' status-chip--success' : ' status-chip--warning'}`}>{selected.status === 'active' ? '已启用' : '待审阅'}</span></div></article>
        <div className="strategy-detail__facts"><div><span>资产范围</span><strong>{selected.assetScopes.join(' · ')}</strong></div><div><span>策略版本</span><strong>{selected.version}</strong></div><div><span>最近信号</span><strong className={selected.signal.tradeAction === 'ENTER_LONG' ? 'is-positive' : 'is-negative'}>{selected.signal.tradeAction}</strong></div><div><span>信号置信度</span><strong>{selected.signal.confidence}</strong></div></div>
        <SignalContract strategy={selected} />
        <div className="strategy-detail__actions"><button className="secondary-button" type="button" onClick={() => navigate('/market')}><CandlestickChart size={15} /> 查看市场快照</button><button className="primary-button" type="button" onClick={() => navigate(`/backtests?mode=strategy&strategy=${selected.id}`)}>选择此策略回测 <ArrowRight size={15} /></button></div>
        <p className="strategy-disclaimer"><CircleAlert size={14} /> 页面只展示本地策略与信号记录；不生成 Broker 请求，也不会提交订单。</p>
      </div>
    </div>
  </section>;
}
