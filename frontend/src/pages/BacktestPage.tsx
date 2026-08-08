import { ArrowRight, BadgeCheck, ChartSpline, CircleAlert, FileBarChart2, FlaskConical, ShieldCheck, SlidersHorizontal, TrendingUp, Workflow } from 'lucide-react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { demoStrategies } from '../demo/strategies';
import './pages.css';

const factorFixtures = [
  { id: 'alpha_0042', formula: 'rank(ts_mean(ret_5, 20)) · zscore(atr_14)', family: '趋势 / 波动', ic: '0.046', ir: '0.81' },
  { id: 'alpha_0137', formula: 'ts_rank(volume_ratio_20, 10) - zscore(drawdown_20)', family: '量价 / 回撤', ic: '0.041', ir: '0.73' },
  { id: 'alpha_0189', formula: 'decay_linear(close / ema_20, 8) · rank(rsi_14)', family: '均线 / 动量', ic: '0.038', ir: '0.68' },
];

function EquityCurve({ equity, id, label }: { equity: number[]; id: string; label: string }) {
  const min = Math.min(...equity);
  const max = Math.max(...equity);
  const span = Math.max(max - min, 1);
  const points = equity.map((value, index) => `${12 + index * (500 / Math.max(equity.length - 1, 1))},${172 - (value - min) / span * 136}`).join(' ');
  return <svg viewBox="0 0 530 190" className="equity-chart" aria-label={`${label} 静态权益曲线`}><defs><linearGradient id={id} x1="0" y1="0" x2="0" y2="1"><stop stopColor="#4161a4" stopOpacity=".38"/><stop offset="1" stopColor="#4161a4" stopOpacity="0"/></linearGradient></defs><polyline points={points} fill="none" stroke="#7f9bca" strokeWidth="3"/><polyline points={`12,184 ${points} 512,184`} fill={`url(#${id})`} stroke="none"/></svg>;
}

export default function BacktestPage() {
  const navigate = useNavigate();
  const [searchParams, setSearchParams] = useSearchParams();
  const mode = searchParams.get('mode') === 'factor' ? 'factor' : 'strategy';
  const strategyId = searchParams.get('strategy');
  const factorId = searchParams.get('factor');
  const strategy = demoStrategies.find((item) => item.id === strategyId) ?? demoStrategies[0];
  const factor = factorFixtures.find((item) => item.id === factorId) ?? factorFixtures[0];
  const backtest = strategy.backtest;
  const metrics = mode === 'factor'
    ? [['Rank IC', factor.ic, 'metric--profit'], ['信息比率', factor.ir, ''], ['最大回撤', backtest.maxDrawdown, 'metric--loss'], ['换手率', '18.4%', '']]
    : [['累计收益', backtest.cumulativeReturn, 'metric--profit'], ['最大回撤', backtest.maxDrawdown, 'metric--loss'], ['夏普比率', backtest.sharpe, ''], ['胜率', backtest.winRate, '']];
  const modeTitle = mode === 'factor' ? '因子回测' : '策略回测';
  const context = mode === 'factor'
    ? { id: factor.id, title: factor.family, formula: factor.formula, subtitle: '因子 → 连续目标仓位', icon: FlaskConical }
    : { id: strategy.id, title: strategy.name, formula: backtest.formula, subtitle: `${strategy.version} · TradeSignal 规则`, icon: Workflow };
  const ContextIcon = context.icon;
  const returnDestination = mode === 'factor' ? '/factors' : '/strategies';
  const returnLabel = mode === 'factor' ? '返回因子挖掘' : '返回策略登记簿';

  const selectMode = (nextMode: 'factor' | 'strategy') => {
    setSearchParams(nextMode === 'factor' ? { mode: 'factor', factor: factor.id } : { mode: 'strategy', strategy: strategy.id });
  };

  return <section className="page page--scroll backtest-page">
    <header className="page-header">
      <div><span className="eyebrow">BACKTEST LAB · FACTOR & STRATEGY EVALUATION</span><h2>回测</h2><p>因子与策略从不同入口进入同一回测工作台；执行假设、成本、数据快照和报告版本必须完整可追溯。</p></div>
      <div className="header-status"><span className="status-chip status-chip--success"><BadgeCheck size={14} /> as-of controlled</span><span className="demo-tag">示例报告</span></div>
    </header>

    <section className="backtest-mode-bar" aria-label="回测类型">
      <div className="backtest-mode-switch"><button type="button" className={mode === 'factor' ? 'is-active' : ''} onClick={() => selectMode('factor')}><FlaskConical size={16} /> 因子回测</button><button type="button" className={mode === 'strategy' ? 'is-active' : ''} onClick={() => selectMode('strategy')}><Workflow size={16} /> 策略回测</button></div>
      <span><ShieldCheck size={14} /> 仅使用已收盘 K 线与固定 as-of 数据边界</span>
    </section>

    <section className="backtest-config">
      <label><span><SlidersHorizontal size={14} /> {mode === 'factor' ? '候选因子' : '策略版本'}</span><select value={mode === 'factor' ? factor.id : strategy.id} onChange={(event) => setSearchParams(mode === 'factor' ? { mode: 'factor', factor: event.target.value } : { mode: 'strategy', strategy: event.target.value })}>{mode === 'factor' ? factorFixtures.map((item) => <option value={item.id} key={item.id}>{item.id} · {item.family}</option>) : demoStrategies.map((item) => <option value={item.id} key={item.id}>{item.name} · {item.version}</option>)}</select></label>
      <label><span>初始净值</span><input defaultValue="100,000" aria-label="初始净值" /></label>
      <label><span>单边手续费</span><input defaultValue="0.02%" aria-label="单边手续费" /></label>
      <label><span>单边滑点</span><input defaultValue="0.01%" aria-label="单边滑点" /></label>
      <label><span>成交假设</span><select defaultValue="next_open"><option value="next_open">下一根开盘</option><option value="close">当前收盘</option></select></label>
      <button type="button" className="primary-button" onClick={() => navigate(returnDestination)}><ArrowRight size={15} /> {returnLabel}</button>
    </section>

    <div className="backtest-summary-grid">
      <article className="strategy-card"><div><span className="strategy-card__icon"><ContextIcon size={20} /></span><div><h3>{context.id}</h3><p>{context.subtitle}</p></div></div><p>{context.title}</p><code>{context.formula}</code>{mode === 'factor' && <small className="backtest-context-note">仓位规则：<code>position = tanh(factor)</code>；报告会保留因子、数据版本与成本假设。</small>}{mode === 'strategy' && <small className="backtest-context-note">策略信号仍需符合交易中台 TradeSignal 格式；本回测不会提交 OrderIntent。</small>}</article>
      <div className="metric-grid">{metrics.map(([label, value, tone]) => <article className="metric-card" key={label}><span>{label}</span><strong className={tone}>{value}</strong></article>)}</div>
    </div>

    <div className="backtest-report-grid">
      <article className="report-card equity-card"><div className="panel-title"><span><ChartSpline size={17} /> Equity curve</span><span>{backtest.range}</span></div><EquityCurve equity={backtest.equity} id={`equity-${mode}-${context.id}`} label={modeTitle} /><div className="equity-card__footer"><span>初始净值 100.0</span><span><TrendingUp size={14} /> 终值 {backtest.equity.at(-1)?.toFixed(1)}</span></div></article>
      <aside className="report-card backtest-audit-card"><div className="panel-title"><span><FileBarChart2 size={17} /> 回测审计边界</span><span className="status-dot status-dot--success" /></div><dl className="metric-list"><div><dt>backtest_kind</dt><dd>{mode === 'factor' ? 'factor.v1' : 'strategy.v1'}</dd></div><div><dt>data_snapshot</dt><dd>{backtest.asOf}</dd></div><div><dt>execution_model</dt><dd>next_open</dd></div><div><dt>cost_model</dt><dd>commission + slippage</dd></div><div><dt>report_status</dt><dd>fixture / backend pending</dd></div></dl><p className="signal-copy">回测引擎接入后，将替换为可复现的任务进度、日志、资金曲线、滚动夏普和完整交易记录。</p></aside>
    </div>

    <section className="report-card trade-table-card"><div className="panel-title"><span><CircleAlert size={17} /> {modeTitle}成交摘录</span><span>Non-investment demo</span></div><div className="trade-table"><div className="trade-table__head"><span>日期</span><span>方向</span><span>入场</span><span>退出</span><span>成交假设</span></div>{backtest.trades.map((row) => <div className="trade-table__row" key={row[0]}>{row.map((cell) => <span key={`${row[0]}-${cell}`}>{cell}</span>)}</div>)}</div><div className="factor-actions"><button className="secondary-button" type="button" onClick={() => navigate('/strategies')}>查看策略登记簿 <ArrowRight size={15} /></button><button className="secondary-button" type="button" onClick={() => navigate('/paper')}>查看 Paper 审计 <ArrowRight size={15} /></button></div></section>
    <p className="factor-mining-notice"><CircleAlert size={14} /> 当前为前端报告与参数界面；尚未调用真实回测引擎或生成交易指令。</p>
  </section>;
}
