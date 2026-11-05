import { Activity, BrainCircuit, CircleAlert, Database, Gauge, Play, RefreshCw, Square, Trash2, Upload } from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import AxisSeriesChart from '../components/charts/AxisSeriesChart';
import MarketInstrumentAutocomplete from '../components/market/MarketInstrumentAutocomplete';
import { formatInstrumentSymbol } from '../features/market-canvas/instrumentDisplay';
import {
  type CanonicalTimeframe,
  type CatalogInstrument,
  listMarketProviders,
  type MarketProvider,
} from '../services/marketApi';
import {
  cancelFactorRun,
  createFactorRun,
  deleteFactor,
  getActiveFactorRun,
  getFactorRun,
  listFactorEngines,
  listFactors,
  publishFactor,
  type Factor,
  type FactorEngine,
  type FactorRun,
} from '../services/mvpApi';
import './pages.css';

const providerLabel = (provider: MarketProvider) => {
  if (provider.provider_id === 'eastmoney_public') return '东方财富 · A 股';
  if (provider.provider_id === 'tencent_us_public') return '腾讯财经 · 美股';
  if (provider.provider_id === 'sina_public') return '新浪财经 · 外汇 / 期货';
  return provider.provider_id;
};

const formatPercent = (value: number | undefined) => `${((value ?? 0) * 100).toFixed(2)}%`;
const formatScore = (value: number | undefined) => Number.isFinite(value) ? (value ?? 0).toFixed(4) : '—';
const waitFor = (milliseconds: number) => new Promise<void>((resolve) => window.setTimeout(resolve, milliseconds));
const clampPercent = (value: number) => Math.max(0, Math.min(100, value));
const trainingPhaseLabels: Record<string, string> = {
  SNAPSHOT_FROZEN: '研究快照已冻结',
  FEATURE_BUILDING: '构建特征与公式空间',
  TRAINING: 'AlphaGPT 强化学习训练',
  CANDIDATE_ASSEMBLY: '整理候选与回测摘要',
  COMPLETED: '训练与验证完成',
  QUEUED: '启动训练工作进程',
};
const trainingPhaseOrder = ['SNAPSHOT_FROZEN', 'FEATURE_BUILDING', 'TRAINING', 'CANDIDATE_ASSEMBLY', 'COMPLETED'];
const deterministicSearchPhases = ['解析已收盘快照', '计算受约束公式', '验证并保留候选'];

type PreparationState = {
  attempt: number;
  message: string;
  phase: 'FREEZING_SNAPSHOT' | 'WAITING_FOR_BARS';
};

type InputFailure = {
  kind: 'INSUFFICIENT_BARS' | 'REQUEST_FAILED';
  message: string;
  requiredBars?: number;
  availableBars?: number;
};

function parseInputFailure(error: unknown): InputFailure {
  const message = error instanceof Error ? error.message : '因子任务创建失败。';
  const insufficient = /insufficient closed bars for snapshot:\s*required\s*(\d+),\s*got\s*(\d+)/i.exec(message);
  if (!insufficient) return { kind: 'REQUEST_FAILED', message };
  return {
    kind: 'INSUFFICIENT_BARS',
    message: '当前数据源的已收盘 K 线数量不足，训练尚未启动。',
    requiredBars: Number(insufficient[1]),
    availableBars: Number(insufficient[2]),
  };
}

function MiniCurve({ values, tone = 'blue', compact = false, xAxisLabel = '样本序号', yAxisLabel = '计算值' }: { values: number[]; tone?: 'blue' | 'green'; compact?: boolean; xAxisLabel?: string; yAxisLabel?: string }) {
  return <AxisSeriesChart compact={compact} series={[{ id: 'value', label: yAxisLabel, values, color: tone === 'green' ? '#0fedbe' : '#7f9bca' }]} xAxisLabel={xAxisLabel} yAxisLabel={yAxisLabel} ariaLabel={`真实${yAxisLabel}序列`} emptyText="等待真实计算序列" />;
}

function TrainingCurve({ best, validation }: { best: number[]; validation: number[] }) {
  return <AxisSeriesChart series={[{ id: 'best', label: '最优 OOS', values: best, color: '#0fedbe' }, { id: 'validation', label: '当前验证', values: validation, color: '#7f9bca' }]} xAxisLabel="训练步" yAxisLabel="样本外分数" ariaLabel="AlphaMaster 训练和验证曲线" emptyText="训练开始后逐步写入 AlphaMaster 真实样本外分数" />;
}

export default function FactorMiningPage() {
  const [providers, setProviders] = useState<MarketProvider[]>([]);
  const [providerId, setProviderId] = useState('');
  const [instrumentQuery, setInstrumentQuery] = useState('');
  const [instrument, setInstrument] = useState<CatalogInstrument | null>(null);
  const [timeframe, setTimeframe] = useState<CanonicalTimeframe>('1d');
  const [barLimit, setBarLimit] = useState('300');
  const [trainSteps, setTrainSteps] = useState('24');
  const [engineId, setEngineId] = useState('deterministic_baseline_v1');
  const [engines, setEngines] = useState<FactorEngine[]>([]);
  const [factors, setFactors] = useState<Factor[]>([]);
  const [run, setRun] = useState<FactorRun | null>(null);
  const [preparation, setPreparation] = useState<PreparationState | null>(null);
  const [inputFailure, setInputFailure] = useState<InputFailure | null>(null);
  const [notice, setNotice] = useState('选择数据源并从联想结果选择标的，再启动真实因子搜索。');
  const [busy, setBusy] = useState(false);
  const [deletingFactorId, setDeletingFactorId] = useState<string | null>(null);

  const provider = providers.find((item) => item.provider_id === providerId) ?? null;
  const selectedEngine = engines.find((item) => item.engine_id === engineId) ?? null;
  const isAlphaMaster = engineId === 'alpha_master_rl_v1';
  const isDeterministicRun = run?.engine_id === 'deterministic_baseline_v1';
  const isTraining = run?.state === 'RUNNING' || run?.state === 'CANCELLING';
  const currentBars = Math.min(10_000, Math.max(40, Number.parseInt(barLimit, 10) || 300));
  const currentTrainSteps = Math.min(500, Math.max(24, Number.parseInt(trainSteps, 10) || 24));
  const isInputBlocked = inputFailure?.kind === 'INSUFFICIENT_BARS';
  const timeframes = useMemo(() => provider ? [...new Set([...provider.native_timeframes, ...provider.derived_timeframes])] : [], [provider]);
  // A live run must not render a previous run's factors as its own result.
  const factorRows = run ? run.candidates : inputFailure ? [] : factors;
  const activeFactor = factorRows[0] ?? null;
  const history = run?.training?.history ?? {};
  const lastHistoryValue = (name: string) => history[name]?.at(-1);
  const currentStep = run?.training?.current_step ?? 0;
  const totalSteps = run?.training?.train_steps ?? run?.train_steps ?? 0;
  const trainingProgress = run?.training
    ? clampPercent(run.training.progress_pct ?? (totalSteps > 0 ? currentStep / totalSteps * 100 : run.state === 'COMPLETED' ? 100 : 0))
    : run?.state === 'COMPLETED' ? 100 : 0;
  const trainingPhase = run?.training?.phase ?? (run?.training?.state === 'RUNNING' ? 'TRAINING' : run?.training?.state);
  const progressPhase = isInputBlocked ? '输入数据不足，训练已阻止'
    : inputFailure ? '创建任务请求失败'
    : preparation
    ? preparation.phase === 'WAITING_FOR_BARS' ? '等待数据中台缓存' : '冻结研究快照'
    : isDeterministicRun && run?.state === 'COMPLETED' ? '受约束基线搜索完成'
    : trainingPhase ? trainingPhaseLabels[trainingPhase] ?? trainingPhase
      : run?.state === 'FAILED' ? '训练失败'
        : run?.state === 'CANCELLING' ? '正在停止训练'
          : '等待训练任务';
  const currentPhaseIndex = preparation ? 0 : Math.max(0, trainingPhaseOrder.indexOf(trainingPhase ?? ''));
  const showLiveDiagnostics = Boolean(preparation || (run && !run.candidates.length && (isTraining || run.state === 'FAILED')));
  const progressMessage = inputFailure?.message
    ?? preparation?.message
    ?? run?.training?.message
    ?? (isDeterministicRun ? run?.events.at(-1)?.message ?? '基线搜索已完成。' : '模型尚未启动。');
  const visibleRunState = isInputBlocked ? 'INPUT_BLOCKED' : inputFailure ? 'REQUEST_FAILED' : preparation ? 'PREPARING' : run?.state ?? 'IDLE';
  const controlsLocked = busy || isTraining;
  const researchAllowed = provider?.data_use?.allowed_uses.includes('FACTOR') ?? false;
  const canStart = Boolean(researchAllowed && instrument && selectedEngine?.status === 'READY' && !busy && !isTraining);

  const refresh = async () => {
    // Engine selection must stay available even when a historical factor
    // artifact is temporarily unavailable (for example, a stopped local S3
    // service).  The launch controls do not depend on the history list.
    const [factorResult, engineResult] = await Promise.allSettled([listFactors(), listFactorEngines()]);
    if (engineResult.status === 'fulfilled') setEngines(engineResult.value.engines);
    if (factorResult.status === 'fulfilled') setFactors(factorResult.value.factors);
    if (engineResult.status === 'rejected') throw engineResult.reason;
    if (factorResult.status === 'rejected') {
      throw new Error(`历史因子暂不可读取；引擎选择和新建训练仍可使用。${factorResult.reason instanceof Error ? ` ${factorResult.reason.message}` : ''}`);
    }
  };

  useEffect(() => { void refresh().catch((error: Error) => setNotice(error.message)); }, []);
  useEffect(() => {
    let active = true;
    void getActiveFactorRun()
      .then((result) => {
        if (!active || !result.run) return;
        setRun(result.run);
        setNotice('已恢复正在执行的因子训练；进度、曲线和日志会继续实时更新。');
      })
      .catch(() => {
        // Recovery is an enhancement. A transient failure must not block a new run.
      });
    return () => { active = false; };
  }, []);
  useEffect(() => {
    let active = true;
    void listMarketProviders().then((result) => {
      if (!active) return;
      const enabled = result.providers.filter((item) => item.status === 'ENABLED');
      setProviders(enabled);
      setProviderId((current) => enabled.some((item) => item.provider_id === current) ? current : enabled[0]?.provider_id ?? '');
    }).catch((error: Error) => { if (active) setNotice(error.message); });
    return () => { active = false; };
  }, []);
  useEffect(() => {
    if (!provider) return;
    if (!timeframes.includes(timeframe)) setTimeframe(timeframes.includes('1d') ? '1d' : timeframes[0] ?? '1d');
  }, [provider, timeframe, timeframes]);
  useEffect(() => {
    if (!run?.run_id || !['RUNNING', 'CANCELLING'].includes(run.state)) return;
    let active = true;
    const poll = async () => {
      try {
        const result = await getFactorRun(run.run_id);
        if (!active) return;
        setRun(result.run);
        if (result.run.state === 'COMPLETED') {
          await refresh();
          if (active) setNotice('AlphaMaster 已完成样本外验证和去相关筛选；候选因子已持久化。');
        } else if (result.run.state === 'FAILED') {
          setNotice(result.run.training?.message ?? 'AlphaMaster 训练失败，请查看训练日志。');
        }
      } catch (error) { if (active) setNotice(error instanceof Error ? error.message : '无法读取训练状态'); }
    };
    void poll();
    // Progress reads only the local run projection/progress file; a short
    // cadence keeps a 24-step MVP run observable without polling providers.
    const timer = window.setInterval(() => void poll(), 300);
    return () => { active = false; window.clearInterval(timer); };
  }, [run?.run_id, run?.state]);

  const selectProvider = (nextProviderId: string) => {
    setProviderId(nextProviderId);
    setInstrument(null);
    setInstrumentQuery('');
    setRun(null);
    setInputFailure(null);
    setNotice('数据源已切换；请从当前来源的联想结果重新选择标的。');
  };
  const selectInstrument = (next: CatalogInstrument) => {
    setInstrument(next);
    setRun(null);
    setInputFailure(null);
    setNotice(`已选择 ${formatInstrumentSymbol(next.symbol, next.venue_id)} · ${next.display_name}。`);
  };
  const selectEngine = (nextEngineId: string) => {
    setEngineId(nextEngineId);
    setRun(null);
    setInputFailure(null);
    if (nextEngineId === 'alpha_master_rl_v1') {
      setTrainSteps((value) => Math.max(24, Number.parseInt(value, 10) || 0).toString());
      setNotice('AlphaMaster 使用独立工作进程：将冻结你填写数量的已收盘 K 线，并展示真实训练曲线与日志。');
    }
  };
  const start = async () => {
    if (!instrument || !provider || !selectedEngine) return;
    if (selectedEngine.status !== 'READY') { setNotice(selectedEngine.message); return; }
    setBusy(true);
    setRun(null);
    setInputFailure(null);
    setBarLimit(String(currentBars));
    setTrainSteps(String(currentTrainSteps));
    setPreparation({ attempt: 0, phase: 'FREEZING_SNAPSHOT', message: '正在冻结已收盘 K 线，并校验研究输入。' });
    setNotice(isAlphaMaster ? '正在冻结数据中台快照并启动 AlphaMaster 强化学习工作进程…' : '正在读取已收盘规范 K 线并冻结本次研究快照…');
    try {
      const payload = {
        provider_id: provider.provider_id,
        instrument_id: instrument.instrument_id,
        timeframe,
        bar_limit: currentBars,
        engine_id: selectedEngine.engine_id,
        train_steps: currentTrainSteps,
      };
      const idempotencyKey = crypto.randomUUID();
      let result: Awaited<ReturnType<typeof createFactorRun>> | null = null;
      for (let attempt = 0; attempt < 90; attempt += 1) {
        result = await createFactorRun(payload, idempotencyKey);
        if (result.state !== 'PENDING') break;
        const retryAfter = Math.max(500, Math.min(result.retry_after_ms ?? 1_000, 2_000));
        const message = result.message ?? '数据中台正在采集并缓存所需的已收盘 K 线。';
        setPreparation({ attempt: attempt + 1, phase: 'WAITING_FOR_BARS', message });
        setNotice(`${message} 将自动重试（第 ${attempt + 1} 次）。`);
        await waitFor(retryAfter);
      }
      if (result?.state === 'PENDING') {
        throw new Error('数据中台在 90 次自动重试后仍未完成缓存；请检查数据源连通性后再次启动。');
      }
      if (!result?.run) throw new Error('训练任务创建未返回 Run 标识。');
      setPreparation(null);
      setRun(result.run);
      if (result.run.state === 'COMPLETED') {
        await refresh();
        setNotice('搜索完成：候选、系数、目标暴露与曲线均来自已收盘快照。');
      } else {
        setNotice('AlphaMaster 已开始训练；页面将每秒刷新真实进度、验证曲线和工作进程日志。');
      }
    } catch (error) {
      setPreparation(null);
      const failure = parseInputFailure(error);
      setInputFailure(failure);
      setNotice(failure.message);
    } finally { setBusy(false); }
  };
  const cancel = async () => {
    if (!run) return;
    try {
      const result = await cancelFactorRun(run.run_id);
      setRun(result.run);
      setNotice('已请求停止训练；工作进程退出后会保留取消状态，不会发布半成品因子。');
    } catch (error) { setNotice(error instanceof Error ? error.message : '停止训练失败'); }
  };
  const publish = async (factor: Factor) => {
    try {
      await publishFactor(factor.factor_id);
      await refresh();
      setNotice(`${factor.factor_id} 已发布，可在自动化策略页面引用该版本。`);
    } catch (error) { setNotice(error instanceof Error ? error.message : '发布失败'); }
  };
  const removeFactor = async (factor: Factor) => {
    const confirmed = window.confirm(`删除因子“${factor.formula}”？\n\n该操作会将它从候选列表移除并撤销发布状态，但会保留训练与验证审计记录。`);
    if (!confirmed) return;
    setDeletingFactorId(factor.factor_id);
    try {
      await deleteFactor(factor.factor_id);
      setFactors((current) => current.filter((item) => item.factor_id !== factor.factor_id));
      setRun((current) => current ? {
        ...current,
        candidates: current.candidates.filter((item) => item.factor_id !== factor.factor_id),
      } : current);
      setNotice(`${factor.formula} 已删除；训练与验证审计记录仍被保留。`);
    } catch (error) {
      setNotice(error instanceof Error ? error.message : '删除因子失败');
    } finally {
      setDeletingFactorId(null);
    }
  };
  const trainingLog = [
    ...(preparation ? [`[准备] ${preparation.phase} · ${preparation.message}${preparation.attempt ? `（自动重试 ${preparation.attempt}）` : ''}`] : []),
    ...(run?.training?.log_tail ?? []),
    ...(run?.events ?? []).map((event) => `[${String(event.sequence).padStart(2, '0')}] ${event.type} · ${event.message}`),
  ];

  return <section className="page page--scroll factor-console-page">
    <header className="route-title"><h2>因子挖掘</h2></header>

    <section className="factor-console__launch" aria-label="因子训练参数">
      <div className="factor-console__section-title"><BrainCircuit size={17} /><div><strong>自动因子搜索</strong><span>AlphaMaster 使用受约束 RPN 公式空间、强化学习、滚动样本外验证与去相关筛选。</span></div></div>
      <div className="factor-console__form">
        <label><span>因子引擎</span><select disabled={controlsLocked} value={engineId} onChange={(event) => selectEngine(event.target.value)}>{engines.map((engine) => <option key={engine.engine_id} value={engine.engine_id}>{engine.display_name} · {engine.status}</option>)}</select></label>
        <label><span>数据源</span><select disabled={controlsLocked} value={providerId} onChange={(event) => selectProvider(event.target.value)}>{providers.map((item) => <option key={item.provider_id} value={item.provider_id}>{providerLabel(item)}</option>)}</select></label>
        <div className="factor-console__instrument"><span>标的</span><MarketInstrumentAutocomplete disabled={controlsLocked} provider={provider} value={instrumentQuery} onChange={(value) => { setInstrumentQuery(value); setInstrument(null); }} onSelect={selectInstrument} placeholder="输入代码、名称或规范标的 ID" ariaLabel="搜索因子标的" /></div>
        <label><span>K 线周期</span><select disabled={controlsLocked} value={timeframe} onChange={(event) => setTimeframe(event.target.value as CanonicalTimeframe)}>{timeframes.map((value) => <option key={value}>{value}</option>)}</select></label>
        <label><span>闭合 K 线数</span><input disabled={controlsLocked} type="number" min={40} max={10000} inputMode="numeric" value={barLimit} onChange={(event) => setBarLimit(event.target.value)} onBlur={() => setBarLimit(String(currentBars))} /></label>
        {isAlphaMaster && <label><span>训练步数</span><input disabled={controlsLocked} inputMode="numeric" min={24} value={trainSteps} onChange={(event) => setTrainSteps(event.target.value)} onBlur={() => setTrainSteps(String(currentTrainSteps))} /></label>}
        <div className="factor-console__actions">
          <button className="primary-button" type="button" disabled={!canStart} onClick={() => void start()}>{busy ? <RefreshCw className="is-spinning" size={15} /> : <Play size={15} />} {isAlphaMaster ? '开始训练' : '启动搜索'}</button>
          {isTraining && <button className="secondary-button factor-console__stop" type="button" onClick={() => void cancel()}><Square size={14} /> 停止</button>}
        </div>
      </div>
      {instrument && <div className="factor-console__selected-instrument">当前标的：<strong>{formatInstrumentSymbol(instrument.symbol, instrument.venue_id)}</strong><span>{instrument.display_name} · {instrument.venue_id}</span></div>}
      {provider && <p className="factor-mining-notice">{researchAllowed ? '来源允许研究计算与回测；Paper 和订单权限单独校验。正式评价还需通过快照、日历与分段预检。' : '当前来源未获研究计算授权，不能启动搜索。'}</p>}
      {!instrument && run && <div className="factor-console__selected-instrument">已恢复训练任务：<strong>{run.instrument_id}</strong><span>{run.provider_id} · {run.timeframe}</span></div>}
      {selectedEngine && <div className={`factor-console__engine-note${selectedEngine.status === 'READY' ? '' : ' is-warning'}`}><span>{selectedEngine.message}</span><small>{selectedEngine.requirements.join(' · ')}</small></div>}
    </section>

    <section className="factor-console__workbench factor-console__workbench--training">
      <article className="factor-console__panel factor-console__panel--curve">
        <header><div><span className="eyebrow">{isInputBlocked ? 'INPUT READINESS CHECK' : inputFailure ? 'MVP API REQUEST FAILURE' : isDeterministicRun ? 'DETERMINISTIC FACTOR SEARCH' : 'ALPHAGPT TRAINING CURVE'}</span><h3>{isInputBlocked ? '训练输入未满足数据要求' : inputFailure ? '创建因子任务失败' : preparation ? '正在准备可审计训练输入' : run?.training?.best_formula ?? activeFactor?.formula ?? '等待训练任务'}</h3></div><span className={`factor-console__run-state factor-console__run-state--${visibleRunState.toLowerCase()}`}>{visibleRunState}</span></header>
        {inputFailure ? <div className="factor-console__training-meta"><span>状态 <strong>未创建 Run</strong></span>{isInputBlocked ? <><span>要求 <strong>{inputFailure.requiredBars ?? '—'} 根闭合 K 线</strong></span><span>当前可用 <strong>{inputFailure.availableBars ?? '—'} 根</strong></span><span>缺口 <strong>{inputFailure.requiredBars !== undefined && inputFailure.availableBars !== undefined ? `${Math.max(0, inputFailure.requiredBars - inputFailure.availableBars)} 根` : '—'}</strong></span></> : <><span>请求 <strong>已到达 API</strong></span><span>结果 <strong>请查看错误详情</strong></span><span>数据状态 <strong>未判定</strong></span></>}</div> : isDeterministicRun ? <div className="factor-console__training-meta"><span>阶段 <strong>{progressPhase}</strong></span><span>候选 <strong>{run?.candidates.length ?? 0}</strong></span><span>最优 Sharpe <strong>{(activeFactor?.metrics.sharpe ?? 0).toFixed(2)}</strong></span><span>最优收益 <strong>{formatPercent(activeFactor?.metrics.total_return)}</strong></span></div> : <div className="factor-console__training-meta"><span>阶段 <strong>{progressPhase}</strong></span><span>进度 <strong>{preparation ? '准备中' : run?.training ? `${currentStep} / ${totalSteps}` : '—'}</strong></span><span>最优 OOS <strong>{formatScore(run?.training?.best_score)}</strong></span><span>当前验证 <strong>{formatScore(history.val_score?.at(-1))}</strong></span></div>}
        {inputFailure ? <div className="factor-console__phase-track factor-console__phase-track--failure" aria-label="任务创建结果"><span className="is-complete"><i>1</i>已提交标的与数据源</span><span className="is-current"><i>!</i>{isInputBlocked ? '闭合 K 线数量不足' : '后端请求失败'}</span></div> : isDeterministicRun ? <div className="factor-console__phase-track factor-console__phase-track--search" aria-label="确定性因子搜索阶段">{deterministicSearchPhases.map((phase, index) => <span key={phase} className={run?.state === 'COMPLETED' ? 'is-complete' : index === 0 ? 'is-current' : ''}><i>{index + 1}</i>{phase}</span>)}</div> : <div className="factor-console__phase-track" aria-label="AlphaMaster 真实训练阶段">{trainingPhaseOrder.map((phase, index) => <span key={phase} className={`${run?.state === 'COMPLETED' || (!preparation && index < currentPhaseIndex) ? 'is-complete' : ''}${(preparation ? index === 0 : run?.state !== 'COMPLETED' && index === currentPhaseIndex) ? ' is-current' : ''}`}><i>{index + 1}</i>{trainingPhaseLabels[phase]}</span>)}</div>}
        <div className={`factor-console__progress${inputFailure ? ' factor-console__progress--blocked' : preparation ? ' factor-console__progress--indeterminate' : ''}`} role="progressbar" aria-label="因子训练进度" aria-valuemin={0} aria-valuemax={100} aria-valuenow={inputFailure || preparation ? undefined : trainingProgress} aria-valuetext={inputFailure ? '训练未启动' : preparation ? progressPhase : `${trainingProgress.toFixed(1)}%`}><span style={inputFailure || preparation ? undefined : { width: `${trainingProgress}%` }} /><strong>{inputFailure ? (isInputBlocked ? '训练未启动：请先补足已收盘 K 线' : '训练未启动：请根据错误详情修复后端请求') : preparation ? `准备阶段 · 自动重试 ${preparation.attempt}` : `${trainingProgress.toFixed(1)}%`}</strong></div>
        <div className="factor-console__chart factor-console__chart--training">{inputFailure ? <div className="factor-console__input-blocked"><CircleAlert size={20} /><strong>{isInputBlocked ? '没有足够的真实历史数据' : 'MVP API 请求失败'}</strong><span>{isInputBlocked && inputFailure.requiredBars !== undefined && inputFailure.availableBars !== undefined ? `请求 ${inputFailure.requiredBars} 根，当前数据源仅返回 ${inputFailure.availableBars} 根闭合 K 线。请改用历史更长的标的或接入可提供归档历史的 Provider。` : inputFailure.message}</span></div> : isDeterministicRun ? <MiniCurve values={activeFactor?.equity_curve ?? []} tone="green" xAxisLabel="回放序号" yAxisLabel="资金权益" /> : <TrainingCurve best={history.best_score ?? []} validation={history.val_score ?? []} />}</div>
        <footer>{isDeterministicRun ? <><span className="factor-console__legend"><i className="factor-console__legend-dot factor-console__legend-dot--best" />最优候选权益曲线</span><span>由当前已收盘快照计算，不含 UI 模拟数据。</span><span>{progressMessage}</span></> : <><span className="factor-console__legend"><i className="factor-console__legend-dot factor-console__legend-dot--best" />最优样本外分数</span><span className="factor-console__legend"><i className="factor-console__legend-dot factor-console__legend-dot--validation" />当前验证分数</span><span>{progressMessage}</span></>}</footer>
      </article>
      <article className="factor-console__panel factor-console__panel--log"><header><div><span className="eyebrow">{inputFailure ? 'INPUT VALIDATION AUDIT' : isDeterministicRun ? 'SEARCH AUDIT STREAM' : 'TRAINING EVENT STREAM'}</span><h3>{inputFailure ? '输入校验日志' : isDeterministicRun ? '搜索审计日志' : '训练日志'}</h3></div><Activity size={16} /></header><pre>{trainingLog.join('\n') || (inputFailure ? `[INPUT_BLOCKED] ${inputFailure.message}${inputFailure.requiredBars !== undefined && inputFailure.availableBars !== undefined ? `\n[BAR_COUNT] required=${inputFailure.requiredBars}; available=${inputFailure.availableBars}` : ''}` : isDeterministicRun ? '搜索结果尚未返回；此处将显示快照解析与候选验证事件。' : '尚未启动任务。选择标的后，此处显示快照冻结、特征构建、强化学习与验证输出。')}</pre></article>
    </section>

    {showLiveDiagnostics && <section className="factor-console__coefficient-grid factor-console__training-diagnostics" aria-label="训练实时诊断">
        <article><span><Gauge size={15} /> 当前验证</span><strong>{formatScore(lastHistoryValue('val_score'))}</strong><small>每一步由 AlphaMaster 样本外折验证返回</small></article>
        <article><span><Activity size={15} /> 最优 OOS</span><strong>{formatScore(run?.training?.best_score)}</strong><small>当前训练截至此步的最佳样本外分数</small></article>
        <article><span><Database size={15} /> 精英池</span><strong>{lastHistoryValue('elite_pool_size')?.toFixed(0) ?? '—'}</strong><small>通过约束与去重后保留的候选数量</small></article>
        <article className="factor-console__coefficient-series"><span>VALIDATION SERIES</span><MiniCurve compact values={history.val_score ?? []} tone="green" xAxisLabel="训练步" yAxisLabel="验证分数" /></article>
    </section>}

    <section className="factor-console__candidates"><header><div><span className="eyebrow">VALIDATED CANDIDATES</span><h3>候选因子版本</h3><p>仅展示真实快照上完成验证的候选。发布后才能由自动化策略和回测引用；无用候选可直接删除，审计记录会保留。</p></div></header><div className="factor-console__table"><div className="factor-console__table-head"><span>公式 / 引擎</span><span>收益</span><span>Sharpe</span><span>OOS</span><span>回撤</span><span>目标暴露</span><span>操作</span></div>{factorRows.map((factor) => <div key={factor.factor_id} className="factor-console__row"><span><strong>{factor.formula}</strong><small>{factor.factor_id} · {factor.engine_id}</small></span><span>{formatPercent(factor.metrics.total_return)}</span><span>{(factor.metrics.sharpe ?? 0).toFixed(2)}</span><span>{formatScore(factor.metrics.alpha_master_oos_score)}</span><span>{formatPercent(factor.metrics.max_drawdown)}</span><span className={factor.coefficient_summary.target_exposure >= 0 ? 'is-positive' : 'is-negative'}>{(factor.coefficient_summary.target_exposure * 100).toFixed(1)}%</span><span className="factor-console__row-actions">{factor.state === 'PUBLISHED' ? <em>已发布</em> : <button className="secondary-button" type="button" disabled={deletingFactorId === factor.factor_id} onClick={() => void publish(factor)}><Upload size={13} /> 发布</button>}<button className="secondary-button factor-console__delete" type="button" disabled={deletingFactorId === factor.factor_id} onClick={() => void removeFactor(factor)}><Trash2 size={13} /> {deletingFactorId === factor.factor_id ? '删除中' : '删除'}</button></span></div>)}</div>{!factorRows.length && <p className="research-empty-state">{inputFailure ? '本次请求在输入校验阶段被阻止，未生成候选因子。' : showLiveDiagnostics ? '训练正在执行。候选公式须通过当前快照的样本外门控后才会显示。' : '尚无真实因子。请选择数据源与标的，再启动搜索或训练。'}</p>}</section>
    <p className="factor-mining-notice"><CircleAlert size={14} /> {notice}</p>
  </section>;
}
