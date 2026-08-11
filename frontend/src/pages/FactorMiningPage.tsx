import { Activity, BrainCircuit, CircleAlert, Database, Gauge, Play, RefreshCw, Upload } from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import type { CanonicalTimeframe } from '../services/marketApi';
import {
  createFactorRun,
  listFactorEngines,
  listFactors,
  publishFactor,
  type Factor,
  type FactorEngine,
  type FactorRun,
} from '../services/mvpApi';
import './pages.css';

function formatPercent(value: number | undefined) {
  return `${((value ?? 0) * 100).toFixed(2)}%`;
}

function MiniCurve({ values, tone = 'blue' }: { values: number[]; tone?: 'blue' | 'green' }) {
  if (values.length < 2) return <div className="factor-console__empty-chart">等待真实运行数据</div>;
  const min = Math.min(...values);
  const max = Math.max(...values);
  const span = Math.max(max - min, 1e-9);
  const points = values.map((value, index) => `${(index / (values.length - 1)) * 100},${100 - ((value - min) / span) * 100}`).join(' ');
  return <svg className={`factor-console__curve factor-console__curve--${tone}`} viewBox="0 0 100 100" preserveAspectRatio="none" aria-label="真实计算序列"><polyline points={points} /></svg>;
}

export default function FactorMiningPage() {
  const [provider, setProvider] = useState('eastmoney_public');
  const [instrument, setInstrument] = useState('');
  const [timeframe, setTimeframe] = useState<CanonicalTimeframe>('1d');
  const [barLimit, setBarLimit] = useState('300');
  const [engineId, setEngineId] = useState('deterministic_baseline_v1');
  const [engines, setEngines] = useState<FactorEngine[]>([]);
  const [factors, setFactors] = useState<Factor[]>([]);
  const [run, setRun] = useState<FactorRun | null>(null);
  const [notice, setNotice] = useState('请选择已在市场行情页加载过的标的，再启动真实因子搜索。');
  const [busy, setBusy] = useState(false);

  const selectedEngine = engines.find((item) => item.engine_id === engineId) ?? null;
  const activeFactor = useMemo(() => run?.candidates[0] ?? factors[0] ?? null, [factors, run]);
  const currentBars = Math.min(500, Math.max(40, Number.parseInt(barLimit, 10) || 300));
  const canStart = Boolean(instrument.trim() && selectedEngine?.status === 'READY' && !busy);

  const refresh = async () => {
    const [factorResult, engineResult] = await Promise.all([listFactors(), listFactorEngines()]);
    setFactors(factorResult.factors);
    setEngines(engineResult.engines);
  };

  useEffect(() => { void refresh().catch((error: Error) => setNotice(error.message)); }, []);

  const start = async () => {
    if (!instrument.trim()) {
      setNotice('请先从市场行情页搜索标的，并粘贴或带入规范标的 ID。');
      return;
    }
    if (!selectedEngine || selectedEngine.status !== 'READY') {
      setNotice(selectedEngine?.message ?? '因子引擎状态尚未就绪。');
      return;
    }
    setBusy(true);
    setNotice('正在读取数据中台的已收盘规范 K 线，并冻结本次快照…');
    try {
      const result = await createFactorRun({
        provider_id: provider,
        instrument_id: instrument.trim(),
        timeframe,
        bar_limit: currentBars,
        engine_id: selectedEngine.engine_id,
      });
      if (result.state === 'PENDING') {
        setNotice(result.message ?? '数据正在缓存，请稍后重试。');
      } else {
        setRun(result.run ?? null);
        await refresh();
        setNotice('搜索完成：候选、因子系数、目标暴露和曲线均由已收盘快照计算。');
      }
    } catch (error) {
      setNotice(error instanceof Error ? error.message : '因子搜索失败');
    } finally {
      setBusy(false);
    }
  };

  const publish = async (factor: Factor) => {
    try {
      await publishFactor(factor.factor_id);
      await refresh();
      setNotice(`${factor.factor_id} 已发布，可在策略页创建策略 revision。`);
    } catch (error) {
      setNotice(error instanceof Error ? error.message : '发布失败');
    }
  };

  return <section className="page page--scroll factor-console-page">
    <header className="page-header factor-console-page__header">
      <div><span className="eyebrow">FACTOR HUB · DISCOVERY CONSOLE</span><h2>因子挖掘</h2><p>对齐 AlphaMaster 的“训练 → 验证 → 系数 → 回测”工作流；当前只允许数据中台的已收盘规范 K 线进入计算。</p></div>
      <div className="header-status"><span className={`status-chip${selectedEngine?.status === 'READY' ? ' status-chip--success' : ' status-chip--warning'}`}>{selectedEngine?.status === 'READY' ? 'ENGINE READY' : 'ENGINE CHECK'}</span><button className="toolbar-button" type="button" onClick={() => void refresh()} disabled={busy}><RefreshCw size={14} /> 同步状态</button></div>
    </header>

    <section className="factor-console__launch" aria-label="因子训练参数">
      <div className="factor-console__section-title"><BrainCircuit size={17} /><div><strong>启动挖掘</strong><span>所有参数将随快照和候选版本记录</span></div></div>
      <div className="factor-console__form">
        <label><span>因子引擎</span><select value={engineId} onChange={(event) => setEngineId(event.target.value)}>{engines.map((engine) => <option key={engine.engine_id} value={engine.engine_id}>{engine.display_name} · {engine.status}</option>)}</select></label>
        <label><span>数据源</span><select value={provider} onChange={(event) => setProvider(event.target.value)}><option value="eastmoney_public">东方财富 · A 股</option><option value="tencent_us_public">腾讯财经 · 美股</option><option value="sina_public">新浪财经 · 外汇/期货</option></select></label>
        <label className="factor-console__instrument"><span>规范标的 ID</span><input value={instrument} onChange={(event) => setInstrument(event.target.value)} placeholder="先在市场行情页搜索并选择标的" /></label>
        <label><span>K 线周期</span><select value={timeframe} onChange={(event) => setTimeframe(event.target.value as CanonicalTimeframe)}>{(['1m', '5m', '15m', '30m', '1h', '4h', '1d', '1month'] as CanonicalTimeframe[]).map((value) => <option key={value}>{value}</option>)}</select></label>
        <label><span>闭合 K 线数</span><input inputMode="numeric" value={barLimit} onChange={(event) => setBarLimit(event.target.value)} /></label>
        <button className="primary-button" type="button" disabled={!canStart} onClick={() => void start()}>{busy ? <RefreshCw className="is-spinning" size={15} /> : <Play size={15} />} 启动搜索</button>
      </div>
      {selectedEngine && <div className={`factor-console__engine-note${selectedEngine.status === 'READY' ? '' : ' is-warning'}`}><span>{selectedEngine.message}</span><small>{selectedEngine.requirements.join(' · ')}</small></div>}
    </section>

    <section className="factor-console__workbench">
      <article className="factor-console__panel factor-console__panel--curve">
        <header><div><span className="eyebrow">VALIDATION CURVE</span><h3>{activeFactor ? activeFactor.formula : '等待运行'}</h3></div><span>{activeFactor ? activeFactor.engine_id : 'NO SNAPSHOT'}</span></header>
        <div className="factor-console__chart"><MiniCurve values={activeFactor?.equity_curve ?? []} tone="green" /></div>
        <footer>{activeFactor ? <><span>总收益 <strong>{formatPercent(activeFactor.metrics.total_return)}</strong></span><span>Sharpe <strong>{(activeFactor.metrics.sharpe ?? 0).toFixed(2)}</strong></span><span>最大回撤 <strong>{formatPercent(activeFactor.metrics.max_drawdown)}</strong></span></> : <span>搜索后显示真实快照权益曲线</span>}</footer>
      </article>
      <article className="factor-console__panel factor-console__panel--log">
        <header><div><span className="eyebrow">RUN EVENT STREAM</span><h3>运行事件</h3></div><Activity size={16} /></header>
        <pre>{run?.events.map((event) => `[${String(event.sequence).padStart(2, '0')}] ${event.type}\n${event.message}`).join('\n\n') ?? '尚未启动任务。选择标的后，事件流会显示快照、计算和验证阶段。'}</pre>
      </article>
    </section>

    <section className="factor-console__coefficient-grid" aria-label="因子系数">
      <article><span><Gauge size={15} /> 因子值</span><strong>{activeFactor?.coefficient_summary.latest_factor_value.toFixed(5) ?? '—'}</strong><small>最后一根闭合 K 线</small></article>
      <article><span><Activity size={15} /> 目标暴露</span><strong>{activeFactor ? `${(activeFactor.coefficient_summary.target_exposure * 100).toFixed(1)}%` : '—'}</strong><small>{activeFactor?.coefficient_summary.direction ?? '等待计算'} · tanh 映射</small></article>
      <article><span><Database size={15} /> 系数分布</span><strong>{activeFactor?.coefficient_summary.stddev.toFixed(5) ?? '—'}</strong><small>正系数占比 {activeFactor ? `${(activeFactor.coefficient_summary.positive_ratio * 100).toFixed(1)}%` : '—'}</small></article>
      <article className="factor-console__coefficient-series"><span>COEFFICIENT SERIES</span><MiniCurve values={activeFactor?.coefficient_series ?? []} /></article>
    </section>

    <section className="factor-console__candidates">
      <header><div><span className="eyebrow">REAL CANDIDATES</span><h3>候选因子版本</h3><p>发布后才能创建策略 revision；回测始终复用当前候选锁定的快照。</p></div></header>
      <div className="factor-console__table"><div className="factor-console__table-head"><span>公式 / 引擎</span><span>收益</span><span>Sharpe</span><span>Sortino</span><span>回撤</span><span>目标暴露</span><span>操作</span></div>{factors.map((factor) => <div key={factor.factor_id} className="factor-console__row"><span><strong>{factor.formula}</strong><small>{factor.factor_id} · {factor.engine_id}</small></span><span>{formatPercent(factor.metrics.total_return)}</span><span>{(factor.metrics.sharpe ?? 0).toFixed(2)}</span><span>{(factor.metrics.sortino ?? 0).toFixed(2)}</span><span>{formatPercent(factor.metrics.max_drawdown)}</span><span className={factor.coefficient_summary.target_exposure >= 0 ? 'is-positive' : 'is-negative'}>{(factor.coefficient_summary.target_exposure * 100).toFixed(1)}%</span><span>{factor.state === 'PUBLISHED' ? <em>已发布</em> : <button className="secondary-button" type="button" onClick={() => void publish(factor)}><Upload size={13} /> 发布</button>}</span></div>)}</div>
      {!factors.length && <p className="research-empty-state">尚无真实因子。请先在市场行情页加载标的 K 线，再启动搜索。</p>}
    </section>
    <p className="factor-mining-notice"><CircleAlert size={14} /> {notice}</p>
  </section>;
}
