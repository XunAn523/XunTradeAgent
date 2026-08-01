import { ArrowRight, BadgeCheck, ChartSpline, CircleAlert, FileBarChart2, FlaskConical, SlidersHorizontal, TrendingUp } from 'lucide-react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { demoStrategies } from '../demo/strategies';
import './pages.css';

export default function FactorBacktestPage() {
  const navigate = useNavigate();
  const [searchParams, setSearchParams] = useSearchParams();
  const selectedId = searchParams.get('strategy');
  const strategy = demoStrategies.find((item) => item.id === selectedId) ?? demoStrategies[0];
  const backtest = strategy.backtest;
  const max = Math.max(...backtest.equity);
  const min = Math.min(...backtest.equity);
  const points = backtest.equity.map((value, index) => `${12 + index * 25},${172 - (value - min) / (max - min) * 136}`).join(' ');
  const fillId = `equityFill-${strategy.id}`;

  return <section className="page page--scroll factor-page">
    <header className="page-header">
      <div><span className="eyebrow">FACTOR RESEARCH · BACKTEST REVIEW</span><h2>{strategy.name}</h2><p>选择已登记的自动化策略，读取其固定版本的本地回测结果。</p></div>
      <div className="header-status"><span className="status-chip status-chip--success"><BadgeCheck size={14} /> verified fixture</span><span className="demo-tag">演示数据</span></div>
    </header>

    <label className="factor-strategy-selector"><span><SlidersHorizontal size={15} /> 回测策略</span><select value={strategy.id} onChange={(event) => setSearchParams({ strategy: event.target.value })} aria-label="选择回测策略">{demoStrategies.map((item) => <option key={item.id} value={item.id}>{item.name} · {item.version}</option>)}</select><small>策略版本和 TradeSignal 由策略登记簿固定；本页面不执行真实回测。</small></label>

    <div className="factor-overview"><article className="strategy-card"><div><span className="strategy-card__icon"><FlaskConical size={20} /></span><div><h3>{strategy.id}</h3><p>{backtest.featureSet} · as-of {backtest.asOf}</p></div></div><p>{strategy.description}</p><code>{backtest.formula}</code></article><div className="metric-grid">{[['累计收益', backtest.cumulativeReturn, 'metric--profit'], ['最大回撤', backtest.maxDrawdown, 'metric--loss'], ['夏普比率', backtest.sharpe, ''], ['胜率', backtest.winRate, '']].map(([label, value, tone]) => <article className="metric-card" key={label}><span>{label}</span><strong className={tone}>{value}</strong></article>)}</div></div>
    <div className="factor-layout"><article className="report-card equity-card"><div className="panel-title"><span><ChartSpline size={17} /> Equity curve</span><span>{backtest.range}</span></div><svg viewBox="0 0 530 190" className="equity-chart" aria-label={`${strategy.name} 静态权益曲线`}><defs><linearGradient id={fillId} x1="0" y1="0" x2="0" y2="1"><stop stopColor="#4161a4" stopOpacity=".38"/><stop offset="1" stopColor="#4161a4" stopOpacity="0"/></linearGradient></defs><polyline points={points} fill="none" stroke="#7f9bca" strokeWidth="3"/><polyline points={`12,184 ${points} 512,184`} fill={`url(#${fillId})`} stroke="none"/></svg><div className="equity-card__footer"><span>初始净值 100.0</span><span><TrendingUp size={14} /> 终值 {backtest.equity.at(-1)?.toFixed(1)}</span></div></article><aside className="report-card"><div className="panel-title"><span><FileBarChart2 size={17} /> TradeSignal 摘要</span><span className="status-dot status-dot--success" /></div><div className={`signal-direction${strategy.signal.tradeAction === 'ENTER_SHORT' ? ' signal-direction--short' : ''}`}>{strategy.signal.tradeAction} <strong>{backtest.signalScore}</strong></div><p className="signal-copy">{backtest.signalCopy}</p><dl className="metric-list"><div><dt>strategy_version</dt><dd>{strategy.signal.strategyVersion}</dd></div><div><dt>snapshot_hash</dt><dd>{strategy.signal.snapshotHash}</dd></div><div><dt>protection_mode</dt><dd>{strategy.signal.protectionMode}</dd></div><div><dt>status</dt><dd>{strategy.signal.status}</dd></div></dl></aside></div>
    <section className="report-card trade-table-card"><div className="panel-title"><span><CircleAlert size={17} /> 回测成交摘录</span><span>Non-investment demo</span></div><div className="trade-table"><div className="trade-table__head"><span>日期</span><span>方向</span><span>入场</span><span>退出</span><span>假设</span></div>{backtest.trades.map((row) => <div className="trade-table__row" key={row[0]}>{row.map((cell) => <span key={`${row[0]}-${cell}`}>{cell}</span>)}</div>)}</div><div className="factor-actions"><button className="secondary-button" type="button" onClick={() => navigate('/strategies')}>查看策略 TradeSignal <ArrowRight size={15} /></button><button className="secondary-button" type="button" onClick={() => navigate('/paper')}>查看关联 Paper 审计 <ArrowRight size={15} /></button></div></section>
  </section>;
}
