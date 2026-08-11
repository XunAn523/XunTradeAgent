import { Activity, ChartNoAxesCombined, CircleAlert, Play, RefreshCw, ShieldCheck } from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import { createBacktest, listFactors, listStrategies, type Backtest, type Factor, type Strategy } from '../services/mvpApi';
import './pages.css';

function formatPercent(value: number | undefined) { return `${((value ?? 0) * 100).toFixed(2)}%`; }

function EquityCurve({ values }: { values: number[] }) {
  if (values.length < 2) return <div className="backtest-console__empty-chart">运行后显示真实权益曲线</div>;
  const min = Math.min(...values);
  const max = Math.max(...values);
  const span = Math.max(max - min, 1e-9);
  const points = values.map((value, index) => `${(index / (values.length - 1)) * 100},${100 - ((value - min) / span) * 100}`).join(' ');
  return <svg className="backtest-console__equity" viewBox="0 0 100 100" preserveAspectRatio="none" aria-label="回测权益曲线"><polyline points={points} /></svg>;
}

export default function BacktestPage() {
  const [mode, setMode] = useState<'factor' | 'strategy'>('factor');
  const [factors, setFactors] = useState<Factor[]>([]);
  const [strategies, setStrategies] = useState<Strategy[]>([]);
  const [resource, setResource] = useState('');
  const [run, setRun] = useState<Backtest | null>(null);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState('选择已发布的真实 revision 后运行回测。');
  const options = useMemo(() => mode === 'factor' ? factors.map((item) => [item.factor_id, item.formula] as const) : strategies.map((item) => [item.strategy_id, item.name] as const), [factors, mode, strategies]);

  const refresh = async () => {
    const [factorResult, strategyResult] = await Promise.all([listFactors(), listStrategies()]);
    setFactors(factorResult.factors);
    setStrategies(strategyResult.strategies);
  };
  useEffect(() => { void refresh().catch((error: Error) => setNotice(error.message)); }, []);
  useEffect(() => { setResource(mode === 'factor' ? factors[0]?.factor_id ?? '' : strategies[0]?.strategy_id ?? ''); }, [mode, factors, strategies]);

  const start = async () => {
    if (!resource) return;
    setBusy(true);
    setNotice('正在锁定 revision、快照哈希和目标暴露，并执行成本约束回放…');
    try {
      const result = await createBacktest(mode, resource);
      setRun(result.run);
      setNotice(`回测已完成：使用 ${result.run.fill_policy}，没有创建任何真实订单。`);
    } catch (error) {
      setNotice(error instanceof Error ? error.message : '回测失败');
    } finally {
      setBusy(false);
    }
  };

  return <section className="page page--scroll backtest-console-page">
    <header className="page-header backtest-console-page__header"><div><span className="eyebrow">BACKTEST · SNAPSHOT REPLAY CONSOLE</span><h2>因子与策略回测</h2><p>参考 AlphaMaster 的验证报告形式；回测只消费锁定快照、因子系数和目标仓位，不向交易中台提交订单。</p></div><div className="header-status"><span className="status-chip status-chip--success">CLOSED-BAR REPLAY</span><button className="toolbar-button" type="button" onClick={() => void refresh()} disabled={busy}><RefreshCw size={14} /> 同步版本</button></div></header>
    <section className="backtest-console__launch">
      <div className="backtest-console__launch-title"><ChartNoAxesCombined size={17} /><div><strong>启动回测</strong><span>revision、快照和成交假设将在报告中绑定</span></div></div>
      <label><span>回测类型</span><select value={mode} onChange={(event) => setMode(event.target.value as 'factor' | 'strategy')}><option value="factor">因子回测</option><option value="strategy">策略回测</option></select></label>
      <label className="backtest-console__resource"><span>版本</span><select value={resource} onChange={(event) => setResource(event.target.value)}><option value="" disabled>选择真实 revision</option>{options.map(([id, title]) => <option key={id} value={id}>{id} · {title}</option>)}</select></label>
      <button className="primary-button" type="button" disabled={!resource || busy} onClick={() => void start()}>{busy ? <RefreshCw className="is-spinning" size={15} /> : <Play size={15} />} 运行回测</button>
    </section>
    <section className="backtest-console__report">
      <article className="backtest-console__equity-panel"><header><div><span className="eyebrow">EQUITY CURVE</span><h3>{run ? `${run.mode === 'factor' ? '因子' : '策略'}回测结果` : '等待回测任务'}</h3></div>{run && <code>{run.snapshot_hash.slice(0, 12)}</code>}</header><div className="backtest-console__chart"><EquityCurve values={run?.equity_curve ?? []} /></div><footer>{run ? <><span>权益点 {run.equity_curve.length}</span><span>状态切换 {run.trades.length}</span><span>{run.fill_policy}</span></> : <span>选择 revision 后执行回放</span>}</footer></article>
      <aside className="backtest-console__metrics"><header><span className="eyebrow">PERFORMANCE</span><h3>绩效指标</h3></header><div><span>总收益</span><strong className={(run?.metrics.total_return ?? 0) >= 0 ? 'is-positive' : 'is-negative'}>{run ? formatPercent(run.metrics.total_return) : '—'}</strong></div><div><span>Sharpe</span><strong>{run ? (run.metrics.sharpe ?? 0).toFixed(2) : '—'}</strong></div><div><span>Sortino</span><strong>{run ? (run.metrics.sortino ?? 0).toFixed(2) : '—'}</strong></div><div><span>最大回撤</span><strong>{run ? formatPercent(run.metrics.max_drawdown) : '—'}</strong></div><div><span>平均换手</span><strong>{run ? formatPercent(run.metrics.turnover) : '—'}</strong></div></aside>
    </section>
    <section className="backtest-console__audit"><ShieldCheck size={17} /><div><strong>可审计回放</strong><span>{run ? `使用因子 ${run.factor_id} 的快照 ${run.snapshot_id}；报告生成于 ${new Date(run.created_at).toLocaleString('zh-CN')}。` : '报告将记录快照哈希、目标仓位和 OHLC 成交假设。'}</span></div></section>
    <section className="backtest-console__trades"><header><div><span className="eyebrow">POSITION TRANSITIONS</span><h3>目标仓位切换</h3></div><Activity size={16} /></header>{run?.trades.length ? <div className="backtest-console__trade-table"><div><span>序号</span><span>方向</span><span>价格</span><span>目标暴露</span></div>{run.trades.map((trade) => <div key={`${trade.index}-${trade.direction}`}><span>{trade.index}</span><span className={trade.direction === 'LONG' ? 'is-positive' : trade.direction === 'SHORT' ? 'is-negative' : ''}>{trade.direction}</span><span>{trade.price.toFixed(4)}</span><span>{(trade.exposure * 100).toFixed(1)}%</span></div>)}</div> : <p className="research-empty-state">完成回测后显示由因子系数触发的真实仓位切换。</p>}</section>
    <p className="factor-mining-notice"><CircleAlert size={14} /> {notice}</p>
  </section>;
}
