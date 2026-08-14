import { Activity, ChartNoAxesCombined, CircleAlert, Play, RefreshCw, ShieldCheck } from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { createBacktest, listFactors, listStrategies, type Backtest, type Factor, type Strategy } from '../services/mvpApi';
import './pages.css';

const formatPercent = (value: number | undefined) => `${((value ?? 0) * 100).toFixed(2)}%`;
const formatNumber = (value: number | undefined) => new Intl.NumberFormat('zh-CN', { maximumFractionDigits: 2 }).format(value ?? 0);

function EquityCurve({ values }: { values: number[] }) {
  if (values.length < 2) return <div className="backtest-console__empty-chart">运行回测后显示资金权益曲线</div>;
  const min = Math.min(...values);
  const max = Math.max(...values);
  const span = Math.max(max - min, 1e-9);
  const points = values.map((value, index) => `${(index / (values.length - 1)) * 100},${100 - ((value - min) / span) * 100}`).join(' ');
  return <svg className="backtest-console__equity" viewBox="0 0 100 100" preserveAspectRatio="none" aria-label="回测权益曲线"><polyline points={points} /></svg>;
}

export default function BacktestPage() {
  const [searchParams, setSearchParams] = useSearchParams();
  const requestedMode = searchParams.get('mode') === 'strategy' ? 'strategy' : 'factor';
  const requestedResource = searchParams.get('resource') ?? '';
  const [mode, setMode] = useState<'factor' | 'strategy'>(requestedMode);
  const [factors, setFactors] = useState<Factor[]>([]);
  const [strategies, setStrategies] = useState<Strategy[]>([]);
  const [resource, setResource] = useState(requestedResource);
  const [initialCash, setInitialCash] = useState('');
  const [initialPosition, setInitialPosition] = useState('');
  const [run, setRun] = useState<Backtest | null>(null);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState('选择已发布版本，填写初始资金与初始持仓后运行回测。');
  const options = useMemo(
    () => mode === 'factor'
      ? factors.map((item) => [item.factor_id, item.formula] as const)
      : strategies.map((item) => [item.strategy_id, item.name] as const),
    [factors, mode, strategies],
  );
  const cash = Number(initialCash);
  const position = Number(initialPosition);
  const validInputs = resource.length > 0 && initialCash.trim() !== '' && initialPosition.trim() !== ''
    && Number.isFinite(cash) && cash >= 0 && Number.isFinite(position);

  const refresh = async () => {
    const [factorResult, strategyResult] = await Promise.all([listFactors(), listStrategies()]);
    setFactors(factorResult.factors);
    setStrategies(strategyResult.strategies);
  };
  useEffect(() => { void refresh().catch((error: Error) => setNotice(error.message)); }, []);
  useEffect(() => {
    setMode(requestedMode);
    setResource(requestedResource);
    setRun(null);
  }, [requestedMode, requestedResource]);

  const selectMode = (nextMode: 'factor' | 'strategy') => {
    setMode(nextMode);
    setResource('');
    setRun(null);
    setSearchParams(nextMode === 'factor' ? {} : { mode: nextMode });
  };

  const start = async () => {
    if (!validInputs) return;
    setBusy(true);
    setNotice('正在按下一根开盘价回放目标仓位，并生成逐笔成交账本。');
    try {
      const result = await createBacktest(mode, resource, cash, position);
      setRun(result.run);
      setNotice(`回测完成：${result.run.trades.length} 笔成交，未创建任何真实订单。`);
    } catch (error) {
      setNotice(error instanceof Error ? error.message : '回测失败');
    } finally {
      setBusy(false);
    }
  };

  return <section className="page page--scroll backtest-console-page">
    <header className="page-header backtest-console-page__header">
      <div><span className="eyebrow">BACKTEST · SNAPSHOT REPLAY CONSOLE</span><h2>因子与策略回测</h2><p>从已冻结快照生成资金曲线与逐笔买卖点；不会向交易中台提交真实订单。</p></div>
      <div className="header-status"><span className="status-chip status-chip--success">CLOSED-BAR REPLAY</span><button className="toolbar-button" type="button" onClick={() => void refresh()} disabled={busy}><RefreshCw size={14} /> 同步版本</button></div>
    </header>
    <section className="backtest-console__launch">
      <div className="backtest-console__launch-title"><ChartNoAxesCombined size={17} /><div><strong>启动回测</strong><span>信号在 t 收盘后确定，并在 t+1 开盘价调仓。</span></div></div>
      <label><span>回测类型</span><select value={mode} onChange={(event) => selectMode(event.target.value as 'factor' | 'strategy')}><option value="factor">因子回测</option><option value="strategy">策略回测</option></select></label>
      <label className="backtest-console__resource"><span>版本</span><select value={resource} onChange={(event) => setResource(event.target.value)}><option value="" disabled>选择已发布 revision</option>{options.map(([id, title]) => <option key={id} value={id}>{id} · {title}</option>)}</select></label>
      <label><span>初始资金</span><input type="number" min="0" step="0.01" inputMode="decimal" value={initialCash} onChange={(event) => setInitialCash(event.target.value)} placeholder="例如 100000" /></label>
      <label><span>初始持仓（数量）</span><input type="number" step="any" inputMode="decimal" value={initialPosition} onChange={(event) => setInitialPosition(event.target.value)} placeholder="例如 0" /></label>
      <button className="primary-button" type="button" disabled={!validInputs || busy} onClick={() => void start()}>{busy ? <RefreshCw className="is-spinning" size={15} /> : <Play size={15} />} 运行回测</button>
    </section>
    <section className="backtest-console__report">
      <article className="backtest-console__equity-panel"><header><div><span className="eyebrow">EQUITY CURVE</span><h3>{run ? `${run.mode === 'factor' ? '因子' : '策略'}资金权益曲线` : '等待回测任务'}</h3></div>{run && <code>{run.snapshot_hash.slice(0, 12)}</code>}</header><div className="backtest-console__chart"><EquityCurve values={run?.equity_curve ?? []} /></div><footer>{run ? <><span>初始权益 {formatNumber(run.metrics.initial_equity)}</span><span>最终权益 {formatNumber(run.metrics.final_equity)}</span><span>成交 {run.metrics.trade_count ?? 0} 笔</span><span>{run.fill_policy}</span></> : <span>填写资金与持仓后执行回放</span>}</footer></article>
      <aside className="backtest-console__metrics"><header><span className="eyebrow">PERFORMANCE</span><h3>资金与绩效</h3></header><div><span>净收益</span><strong className={(run?.metrics.net_profit ?? 0) >= 0 ? 'is-positive' : 'is-negative'}>{run ? formatNumber(run.metrics.net_profit) : '—'}</strong></div><div><span>总收益</span><strong className={(run?.metrics.total_return ?? 0) >= 0 ? 'is-positive' : 'is-negative'}>{run ? formatPercent(run.metrics.total_return) : '—'}</strong></div><div><span>Sharpe</span><strong>{run ? (run.metrics.sharpe ?? 0).toFixed(2) : '—'}</strong></div><div><span>最大回撤</span><strong>{run ? formatPercent(run.metrics.max_drawdown) : '—'}</strong></div><div><span>最终持仓</span><strong>{run ? formatNumber(run.final_position) : '—'}</strong></div></aside>
    </section>
    <section className="backtest-console__audit"><ShieldCheck size={17} /><div><strong>可审计回放</strong><span>{run ? `快照 ${run.snapshot_id}；初始现金 ${formatNumber(run.initial_cash)}，初始持仓 ${formatNumber(run.initial_position)}。当前 MVP 不计费用和滑点，允许小数仓位及合成空头，结果仅作研究用途。` : '报告将记录快照哈希、初始资金、初始持仓、每笔成交、现金与仓位变动。'}</span></div></section>
    <section className="backtest-console__trades"><header><div><span className="eyebrow">EXECUTION LEDGER</span><h3>买卖点与成交账本</h3></div><Activity size={16} /></header>{run?.trades.length ? <div className="backtest-console__trade-table backtest-console__trade-table--fills"><div><span>序号 / 时间</span><span>操作</span><span>成交数量</span><span>成交价</span><span>成交额</span><span>持仓变化</span><span>现金变化</span></div>{run.trades.map((trade) => <div key={trade.sequence}><span><b>{trade.sequence}</b><small>{new Date(trade.open_time).toLocaleString('zh-CN')}</small></span><span className={trade.side === 'BUY' ? 'is-positive' : 'is-negative'}>{trade.side}</span><span>{formatNumber(trade.quantity)}</span><span>{formatNumber(trade.price)}</span><span>{formatNumber(trade.notional)}</span><span>{formatNumber(trade.position_before)} → {formatNumber(trade.position_after)}</span><span>{formatNumber(trade.cash_before)} → {formatNumber(trade.cash_after)}</span></div>)}</div> : <p className="research-empty-state">完成回测后显示按目标仓位变化生成的真实回放买卖点。</p>}</section>
    <p className="factor-mining-notice"><CircleAlert size={14} /> {notice}</p>
  </section>;
}
