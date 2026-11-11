import { useEffect, useMemo, useRef, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import './research-simplified.css';
import {
  type AgentCapability,
  type AgentModelProvider,
  type AgentRun,
  type AgentRunEvent,
  type AgentSourceProfile,
  type AgentReplayCatalog,
  type AnalysisSnapshot,
  createAgentRun,
  createAnalysisSnapshot,
  getAgentCapabilities,
  getAgentRun,
  getAnalysisSnapshotBars,
} from '../services/agentApi';
import {
  type CanonicalMarketBar,
  type CanonicalTimeframe,
  type CatalogInstrument,
  listMarketProviders,
  type MarketProvider,
  searchMarketInstruments,
} from '../services/marketApi';
import { formatInstrumentSymbol } from '../features/market-canvas/instrumentDisplay';
import InteractiveCandlestickChart from '../components/charts/InteractiveCandlestickChart';
import { useRequestScope } from '../hooks/useRequestScope';
import { terminalRunStates, useAgentRunWatcher } from '../hooks/useAgentRunWatcher';

type StageKey = 'diagnosis' | 'decision';
type LiveTurnTab = 'progress' | 'output' | 'evidence';
type DataSnapshotState = 'ready' | 'loading' | 'validated';
type ToolStatus = 'completed' | 'running' | 'pending';
type SnapshotBarsState = 'idle' | 'loading' | 'ready' | 'failed';

const stageGroups: Array<{
  id: StageKey;
  phase: string;
  title: string;
  subtitle: string;
  tools: string[];
}> = [
  {
    id: 'diagnosis',
    phase: '阶段一',
    title: '市场诊断',
    subtitle: '先建立可审阅的市场事实',
    tools: ['market.snapshot', 'factor.signal', 'price-action-decision'],
  },
  {
    id: 'decision',
    phase: '阶段二',
    title: '交易决策',
    subtitle: '再构造受约束的非可执行信号',
    tools: ['price-action-decision', 'trading.create_intent', 'trading.precheck', 'trading.submit_intent'],
  },
];

const timeframes: CanonicalTimeframe[] = ['1m', '5m', '15m', '1h', '4h', '1d'];

function displayInstrument(instrumentId: string): string {
  const parts = instrumentId.split(':');
  if (parts.length < 3) return instrumentId;
  const suffix = parts[1] === 'CN.SSE' ? '.SH' : parts[1] === 'CN.SZSE' ? '.SZ' : parts[1] === 'CN.BSE' ? '.BJ' : '';
  return `${parts[2]}${suffix}`;
}

function eventText(event: AgentRunEvent): string {
  const payload = event.payload;
  if (event.type === 'plan_updated' && typeof payload.objective === 'string') return `研究目标已归档：${payload.objective}`;
  if (event.type === 'analysis_message' && typeof payload.content === 'string') return payload.content;
  if (event.type === 'model_stream') return '模型正在返回可见的结构化分析结果。';
  if (event.type === 'phase_changed' && typeof payload.state === 'string') return `后端阶段状态：${payload.state}`;
  if ((event.type === 'tool_started' || event.type === 'tool_completed') && typeof payload.tool === 'string') return `${payload.tool} ${event.type === 'tool_started' ? '开始执行' : '已完成'}`;
  if (event.type === 'decision_updated' && typeof payload.stage === 'string') return `${payload.stage} 决策结果已写入后端审计记录。`;
  if (event.type === 'artifact_created') return 'TradeSignal 产物已由后端创建。';
  if (event.type === 'run_completed') return '研究回合已完成。';
  if (event.type === 'run_failed') {
    const detail = typeof payload.detail === 'string' ? `（${payload.detail}）` : '';
    return typeof payload.message === 'string' ? `${payload.message}${detail}` : '研究回合失败。';
  }
  return event.type;
}

function streamLabel(event: AgentRunEvent): string {
  if (event.type === 'plan_updated' && typeof event.payload.objective === 'string') return '研究目标';
  if (event.type === 'analysis_message') {
    const stage = typeof event.payload.stage === 'string' ? event.payload.stage : 'agent';
    return stage === 'stage1' ? 'Agent · 阶段一' : stage === 'stage2' ? 'Agent · 阶段二' : 'Agent';
  }
  return event.type;
}

function eventStage(event: AgentRunEvent): StageKey | null {
  const stage = event.payload.stage;
  if (stage === 'stage1') return 'diagnosis';
  if (stage === 'stage2') return 'decision';
  if (event.type === 'tool_started' || event.type === 'tool_completed') {
    const tool = event.payload.tool;
    if (typeof tool === 'string' && tool.endsWith('.stage1')) return 'diagnosis';
    if (typeof tool === 'string' && tool.endsWith('.stage2')) return 'decision';
  }
  if (event.type === 'phase_changed') {
    if (['queued', 'loading_snapshot', 'diagnosing'].includes(String(event.payload.state ?? ''))) return 'diagnosis';
    if (event.payload.state === 'deciding') return 'decision';
  }
  return null;
}

function toolDescription(capability: AgentCapability): string {
  if (capability.output) return capability.output;
  if (capability.status === 'reserved') return '能力已登记，当前 MVP 未启用。';
  return capability.creates_order ? '由交易中台受控执行。' : '后端已注册能力。';
}

export default function ResearchRunPage() {
  const [params, setParams] = useSearchParams();
  const restoreId = params.get('run');
  const restored = useRef<string | null>(null);
  const [view, setView] = useState<'result' | 'evidence' | 'progress' | 'data'>('result');
  const [activeStage, setActiveStage] = useState<StageKey>('diagnosis');
  const [sourceProfiles, setSourceProfiles] = useState<AgentSourceProfile[]>([]);
  const [replayCatalog,setReplayCatalog] = useState<AgentReplayCatalog | null>(null);
  const [capabilities, setCapabilities] = useState<AgentCapability[]>([]);
  const [modelProviders, setModelProviders] = useState<AgentModelProvider[]>([]);
  const [selectedModelProviderId, setSelectedModelProviderId] = useState('');
  const [marketProviders, setMarketProviders] = useState<MarketProvider[]>([]);
  const [source, setSource] = useState('');
  const [instrumentId, setInstrumentId] = useState('');
  const [instrumentQuery, setInstrumentQuery] = useState('');
  const [instrumentSuggestions, setInstrumentSuggestions] = useState<CatalogInstrument[]>([]);
  const [instrumentSuggestionsOpen, setInstrumentSuggestionsOpen] = useState(false);
  const [loadingInstrumentSuggestions, setLoadingInstrumentSuggestions] = useState(false);
  const [timeframe, setTimeframe] = useState<CanonicalTimeframe>(timeframes.includes(params.get('timeframe') as CanonicalTimeframe) ? params.get('timeframe') as CanonicalTimeframe : '1d');
  const [klineCount, setKlineCount] = useState('300');
  const [objective, setObjective] = useState('评估当前趋势、风险位与可观察的开仓条件。');
  const [dataSnapshotState, setDataSnapshotState] = useState<DataSnapshotState>('ready');
  const [snapshot, setSnapshot] = useState<AnalysisSnapshot | null>(null);
  const [snapshotBars, setSnapshotBars] = useState<CanonicalMarketBar[]>([]);
  const [snapshotBarsState, setSnapshotBarsState] = useState<SnapshotBarsState>('idle');
  const [run, setRun] = useState<AgentRun | null>(null);
  const [runningStage, setRunningStage] = useState<StageKey | null>(null);
  const [liveTurnTab, setLiveTurnTab] = useState<LiveTurnTab>('progress');
  const [apiError, setApiError] = useState<string | null>(null);
  const requests = useRequestScope();
  const blurTimer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  const { watch: watchRun, cancel: cancelRun, events, truncated, streamWarning } = useAgentRunWatcher({
    onRun: (latestRun) => {
      setRun(latestRun);
      if (terminalRunStates.has(latestRun.state)) {
        setRunningStage(null);
        setView(current => current === 'progress' ? 'result' : current);
        if (latestRun.decision) setActiveStage('decision');
        if (latestRun.error) {
          const detail = latestRun.error.detail ? `（${latestRun.error.detail}）` : '';
          if (latestRun.error.code === 'AGENT_MODEL_UNAVAILABLE' && latestRun.model_provider_id !== 'deterministic'
            && modelProviders.some((provider) => provider.provider_id === 'deterministic')) {
            setSelectedModelProviderId('deterministic');
            setApiError(`${latestRun.error.message}${detail}。远程模型不可用，已切换为 deterministic；可重新开始分析。`);
          } else setApiError(`${latestRun.error.message}${detail}`);
        }
      } else {
        const stage = latestRun.state === 'deciding' ? 'decision' : 'diagnosis';
        setActiveStage(stage); setRunningStage(stage);
      }
    },
    onEvent: (event) => {
      if (event.type !== 'phase_changed') return;
      if (event.payload.state === 'deciding') { setActiveStage('decision'); setRunningStage('decision'); }
    },
    onStopped: (error) => { setRunningStage(null); setApiError(error); },
  });

  useEffect(() => () => clearTimeout(blurTimer.current), []);

  useEffect(() => {
    const request = requests.begin('capabilities');
    void getAgentCapabilities(request.signal)
      .then((response) => {
        if (!request.current()) return;
        setSourceProfiles(response.sources);
        setCapabilities([...response.skills, ...response.mcp]);
        setReplayCatalog(response.replay_catalog ?? null);
        const configuredModels = (response.model_providers ?? []).filter((provider) => provider.credential_configured);
        setModelProviders(configuredModels);
        setSelectedModelProviderId((current) => (
          configuredModels.some((provider) => provider.provider_id === current)
            ? current
            : response.active_model_provider_id && configuredModels.some((provider) => provider.provider_id === response.active_model_provider_id)
              ? response.active_model_provider_id
              : configuredModels[0]?.provider_id ?? ''
        ));
        setSource((current) => current || response.sources.find(item => item.provider_id === params.get('provider_id'))?.provider_id || response.sources[0]?.provider_id || '');
      })
      .catch((error) => {
        if (!request.current()) return;
        setApiError(error instanceof Error ? error.message : '无法读取 Agent 后端能力目录。');
      });
    return () => requests.cancel('capabilities');
  }, [requests]);

  useEffect(() => {
    const request = requests.begin('providers');
    void listMarketProviders(request.signal)
      .then((response) => {
        if (request.current()) setMarketProviders(response.providers);
      })
      .catch(() => {
        if (request.current()) setMarketProviders([]);
      });
    return () => requests.cancel('providers');
  }, [requests]);

  useEffect(() => {
    if (!restoreId || restored.current === restoreId) return;
    const request = requests.begin('restore-run');
    cancelRun(); setRun(null); setSnapshot(null); setApiError(null);
    void getAgentRun(restoreId, request.signal).then(({ run: value }) => {
      if (!request.current()) return;
      restored.current = value.run_id;
      setRun(value); setSnapshot(value.snapshot); setSource(value.snapshot.provider_id);
      setTimeframe(value.snapshot.timeframe); setInstrumentId(value.snapshot.instrument_id);
      setInstrumentQuery(displayInstrument(value.snapshot.instrument_id));
      setDataSnapshotState('validated');
      void watchRun(value);
    }).catch(error => { if (request.current()) setApiError(error instanceof Error ? error.message : '无法读取研究记录'); });
    return () => requests.cancel('restore-run');
  }, [restoreId, requests, cancelRun, watchRun]);

  const sourceProfile = sourceProfiles.find((profile) => profile.provider_id === source) ?? null;
  const selectedModelProvider = modelProviders.find((provider) => provider.provider_id === selectedModelProviderId) ?? null;
  const displayedModelProvider = modelProviders.find((provider) => provider.provider_id === run?.model_provider_id)
    ?? selectedModelProvider;
  const instrumentSearchProvider = marketProviders.find((provider) => (
    provider.provider_id === source
    && provider.status === 'ENABLED'
    && provider.supports_instrument_search
  )) ?? null;
  const replaySelection=source===replayCatalog?.provider_id && replayCatalog?.data_kind==='SYNTHETIC_FIXTURE';
  const instrumentSelectionEnabled=Boolean(instrumentSearchProvider) || replaySelection;
  const parsedKlineCount = Number(klineCount);
  const hasValidKlineCount = Number.isInteger(parsedKlineCount) && parsedKlineCount >= 1 && parsedKlineCount <= 5000;
  const selectedGroup = stageGroups.find((group) => group.id === activeStage)!;
  const isRunning = runningStage !== null;
  const displayTarget = displayInstrument(snapshot?.instrument_id ?? instrumentId);
  const hasUnresolvedRun = Boolean(run && !terminalRunStates.has(run.state) && !isRunning);
  const canStart = Boolean(dataSnapshotState === 'validated' && snapshot && objective.trim().length >= 3 && !isRunning && !hasUnresolvedRun);
  const runReadiness = dataSnapshotState === 'loading' ? '正在验证输入快照' : !snapshot
    ? '下一步：获取并验证数据快照'
    : objective.trim().length < 3
      ? '下一步：填写研究目标'
      : isRunning
        ? '后端正在分析'
        : hasUnresolvedRun ? '请重试读取原运行进度' : '已就绪，可开始分析';

  useEffect(() => {
    const keyword = instrumentQuery.trim();
    if (replaySelection && replayCatalog) {
      requests.cancel('suggestions');
      const normalized=keyword.toLocaleLowerCase();
      setInstrumentSuggestions(keyword ? replayCatalog.instruments.filter((item)=>
        [item.instrument_id,item.symbol,item.display_name].some((value)=>value.toLocaleLowerCase().includes(normalized))) : []);
      setLoadingInstrumentSuggestions(false);
      return () => requests.cancel('suggestions');
    }
    if (!keyword || !instrumentSearchProvider) {
      setInstrumentSuggestions([]);
      setLoadingInstrumentSuggestions(false);
      return undefined;
    }
    const request = requests.begin('suggestions');
    const timer = window.setTimeout(() => {
      setLoadingInstrumentSuggestions(true);
      void searchMarketInstruments(instrumentSearchProvider.provider_id, keyword, undefined, request.signal)
        .then((response) => { if (request.current()) setInstrumentSuggestions(response.instruments); })
        .catch(() => { if (request.current()) setInstrumentSuggestions([]); })
        .finally(() => { if (request.finish()) setLoadingInstrumentSuggestions(false); });
    }, 220);
    return () => { requests.cancel('suggestions'); window.clearTimeout(timer); };
  }, [instrumentQuery, instrumentSearchProvider, replaySelection, replayCatalog, requests]);

  useEffect(() => {
    if (!snapshot || view !== 'data') {
      setSnapshotBars([]);
      setSnapshotBarsState('idle');
      return undefined;
    }
    const request = requests.begin('snapshot-bars');
    setSnapshotBarsState('loading');
    void getAnalysisSnapshotBars(snapshot.snapshot_id, request.signal)
      .then((response) => {
        if (!request.current() || response.snapshot_id !== snapshot.snapshot_id) return;
        setSnapshotBars(response.bars);
        setSnapshotBarsState('ready');
      })
      .catch(() => {
        if (!request.current()) return;
        setSnapshotBars([]);
        setSnapshotBarsState('failed');
      });
    return () => requests.cancel('snapshot-bars');
  }, [snapshot, view, requests]);

  const stageStatus = (stage: StageKey): ToolStatus => {
    if (stage === 'diagnosis' && run?.diagnosis) return 'completed';
    if (stage === 'decision' && run?.decision) return 'completed';
    if (stage === 'diagnosis' && ['created', 'queued', 'loading_snapshot', 'diagnosing'].includes(run?.state ?? '')) return 'running';
    if (stage === 'decision' && run?.state === 'deciding') return 'running';
    if (runningStage === stage) return 'running';
    return 'pending';
  };

  const visibleCapabilities = useMemo(
    () => selectedGroup.tools
      .map((name) => capabilities.find((capability) => capability.name === name))
      .filter((capability): capability is AgentCapability => Boolean(capability)),
    [capabilities, selectedGroup.tools],
  );

  const resetInputState = () => {
    requests.cancel('snapshot'); requests.cancel('create-run'); requests.cancel('snapshot-bars');
    cancelRun();
    setRunningStage(null);
    setDataSnapshotState('ready');
    setSnapshot(null);
    setRun(null);
    restored.current = null;
    setParams(current => { const next = new URLSearchParams(current); next.delete('run'); return next; }, { replace: true });
    setApiError(null);
  };

  const selectInstrument = (instrument: CatalogInstrument) => {
    setInstrumentId(instrument.instrument_id);
    setInstrumentSuggestionsOpen(false);
    setInstrumentQuery(`${formatInstrumentSymbol(instrument.symbol, instrument.venue_id)} · ${instrument.display_name}`);
    resetInputState();
  };

  const contextKey = `${params.get('provider_id') ?? ''}:${params.get('instrument_id') ?? ''}`;
  const resolvedContext = useRef('');
  useEffect(() => {
    const target = params.get('instrument_id');
    if (restoreId || !target || source !== params.get('provider_id') || resolvedContext.current === contextKey) return;
    const local = replaySelection ? replayCatalog?.instruments.find(item => item.instrument_id === target) : null;
    if (local) { resolvedContext.current = contextKey; selectInstrument(local); return; }
    if (!instrumentSearchProvider) return;
    const request = requests.begin('context-instrument');
    void searchMarketInstruments(source, target, undefined, request.signal).then(result => {
      if (!request.current()) return;
      const item = result.instruments.find(candidate => candidate.instrument_id === target);
      if (item) { resolvedContext.current = contextKey; selectInstrument(item); }
      else setApiError('当前来源未找到传入的标的，请重新选择。');
    }).catch(error => { if (request.current()) setApiError(error instanceof Error ? error.message : '无法确认研究标的'); });
    return () => requests.cancel('context-instrument');
  }, [contextKey, restoreId, source, replaySelection, replayCatalog, instrumentSearchProvider, requests]);

  const validateSnapshot = async () => {
    if (!sourceProfile) {
      setApiError('正在读取后端数据源能力，请稍后再试。');
      return;
    }
    if (!hasValidKlineCount) {
      setApiError('K 线数量必须是 1–5000 的整数。');
      return;
    }
    if (!instrumentId) {
      setApiError('请从搜索结果中选择一个股票标的。');
      return;
    }
    resetInputState();
    const request = requests.begin('snapshot');
    setDataSnapshotState('loading');
    setActiveStage('diagnosis');
    setApiError(null);
    try {
      const response = await createAnalysisSnapshot({
        provider_id: sourceProfile.provider_id,
        instrument_id: instrumentId.trim(),
        timeframe,
        bar_limit: parsedKlineCount,
        include_forming_context: sourceProfile.allow_forming_context,
        refresh: sourceProfile.analysis_mode === 'LIVE_OBSERVATION',
      }, request.signal);
      if (!request.current()) return;
      setSnapshot(response.snapshot);
      setRun(null);
      setDataSnapshotState('validated');
    } catch (error) {
      if (!request.current()) return;
      setDataSnapshotState('ready');
      setApiError(error instanceof Error ? error.message : '数据获取或验证失败。');
    } finally { request.finish(); }
  };

  const runAnalysis = async () => {
    if (!canStart || requests.pending('create-run')) return;
    if (!snapshot) {
      setApiError('请先获取并验证数据快照。');
      setActiveStage('diagnosis');
      return;
    }
    if (objective.trim().length < 3) {
      setApiError('请填写至少 3 个字符的研究目标。');
      return;
    }
    const request = requests.begin('create-run');
    setRunningStage('diagnosis');
    setActiveStage('diagnosis');
    setApiError(null);
    try {
      const response = await createAgentRun('local-default', {
        mode: 'research',
        thread_id: 'agent-research-01',
        snapshot_id: snapshot.snapshot_id,
        snapshot_hash: snapshot.snapshot_hash,
        objective: objective.trim(),
        model_provider_id: selectedModelProviderId || undefined,
      }, request.signal);
      if (!request.current()) return;
      restored.current = response.run.run_id;
      setParams(current => { const next = new URLSearchParams(current); next.set('run', response.run.run_id); return next; });
      setRun(response.run);
      setView('progress');
      setLiveTurnTab('progress');
      void watchRun(response.run);
    } catch (error) {
      if (!request.current()) return;
      setRunningStage(null);
      setApiError(error instanceof Error ? error.message : 'Agent 分析请求失败。');
    } finally { request.finish(); }
  };

  const activeReasoningNodes = selectedGroup.id === 'diagnosis'
    ? run?.diagnosis?.evidence ?? []
    : run?.decision?.decision_trace ?? [];
  const activeStageOutput = selectedGroup.id === 'diagnosis' ? run?.diagnosis : run?.decision;
  const activeModelOutput = useMemo(() => {
    if (activeStageOutput) return JSON.stringify(activeStageOutput, null, 2);
    const stage = selectedGroup.id === 'diagnosis' ? 'stage1' : 'stage2';
    const streamed = events
      .filter((event) => event.type === 'model_stream' && event.payload.stage === stage)
      .map((event) => typeof event.payload.content === 'string' ? event.payload.content : '')
      .join('');
    if (streamed) return streamed;
    return activeStageOutput ? JSON.stringify(activeStageOutput, null, 2) : '';
  }, [activeStageOutput, events, selectedGroup.id]);
  const activeStageEvents = useMemo(() => events.filter((event) => {
    const stage = eventStage(event);
    return stage === selectedGroup.id || (selectedGroup.id === 'diagnosis' && event.type === 'plan_updated');
  }), [events, selectedGroup.id]);

  return <section className="page page--scroll research-workspace simplified-research">
    <header className="route-title"><h2>Agent 研究</h2>{run && <span data-testid="agent-run-state">{run.state.toUpperCase()} · {selectedGroup.phase}</span>}</header>
    <section className="research-panel research-inputs" aria-label="研究配置">
      <div className="research-form">
        <label>研究标的<input value={instrumentQuery} aria-label="搜索并选择股票标的" placeholder={replaySelection ? '搜索 600519 或模拟标的名称' : '搜索股票代码或名称'}
          disabled={dataSnapshotState === 'loading' || !instrumentSelectionEnabled || isRunning || hasUnresolvedRun}
          onFocus={() => { clearTimeout(blurTimer.current); setInstrumentSuggestionsOpen(true); }}
          onBlur={() => { clearTimeout(blurTimer.current); blurTimer.current = setTimeout(() => setInstrumentSuggestionsOpen(false), 120); }}
          onChange={event => { setInstrumentQuery(event.target.value); setInstrumentId(''); setInstrumentSuggestionsOpen(true); resetInputState(); }}
          onKeyDown={event => { if (event.key === 'Enter' && instrumentSuggestions[0]) { event.preventDefault(); selectInstrument(instrumentSuggestions[0]); } }} />
          {instrumentSuggestionsOpen && instrumentQuery.trim() && <div className="research-suggestions" role="listbox" aria-label="股票模糊查询结果">{loadingInstrumentSuggestions ? <span>正在查询…</span> : instrumentSuggestions.map(item => <button key={item.instrument_id} type="button" role="option" onMouseDown={event => event.preventDefault()} onClick={() => selectInstrument(item)}>{formatInstrumentSymbol(item.symbol, item.venue_id)} · {item.display_name}</button>)}</div>}
        </label>
        <label>周期<select aria-label="研究周期" value={timeframe} disabled={isRunning || hasUnresolvedRun || dataSnapshotState === 'loading'} onChange={event => { setTimeframe(event.target.value as CanonicalTimeframe); resetInputState(); }}>{timeframes.map(item => <option key={item}>{item}</option>)}</select></label>
      </div>
      <label className="research-objective">研究目标<textarea value={objective} disabled={isRunning || hasUnresolvedRun} onChange={event => setObjective(event.target.value)} placeholder="输入本次研究目标；将随创建回合请求提交到后端" rows={2} /></label>
      <details className="analysis-settings"><summary>分析设置 · {selectedModelProvider?.model ?? selectedModelProviderId} · {source}</summary>
        <div className="research-form">
          <label>数据来源<select aria-label="研究数据来源" value={source} disabled={isRunning || hasUnresolvedRun || dataSnapshotState === 'loading'} onChange={event => { setSource(event.target.value); setInstrumentId(''); setInstrumentQuery(''); resetInputState(); }}>{sourceProfiles.map(item => <option key={item.provider_id} value={item.provider_id}>{item.provider_id === replayCatalog?.provider_id ? '内置模拟数据' : item.provider_id}</option>)}</select></label>
          <label>下一次分析模型<select aria-label="Agent 分析模型" value={selectedModelProviderId} disabled={isRunning || hasUnresolvedRun || !modelProviders.length} onChange={event => setSelectedModelProviderId(event.target.value)}>{modelProviders.map(item => <option key={item.provider_id} value={item.provider_id}>{item.model ? `${item.provider_id} · ${item.model}` : item.provider_id}</option>)}</select></label>
          <label>K 线数量<input aria-label="获取K线数量" type="number" min="1" max="5000" value={klineCount} disabled={isRunning || hasUnresolvedRun || dataSnapshotState === 'loading'} onChange={event => { setKlineCount(event.target.value); resetInputState(); }} /></label>
        </div>
        <p>模型与来源的修改用于下一次分析。获取数据不会自动调用模型。</p>
      </details>
      <div className="research-actions">
        <button className={snapshot ? 'secondary-button' : 'primary-button'} type="button" disabled={isRunning || hasUnresolvedRun || dataSnapshotState === 'loading' || !sourceProfile || !instrumentId} onClick={validateSnapshot}>{dataSnapshotState === 'loading' ? '验证中' : snapshot ? '已验证' : '获取/验证'}</button>
        <button className={snapshot ? 'primary-button' : 'secondary-button'} type="button" disabled={!canStart} onClick={runAnalysis}>{isRunning ? '分析中' : '开始分析'}</button>
        {hasUnresolvedRun && <button type="button" onClick={() => { if (run) { setApiError(null); void watchRun(run); } }}>重试读取进度</button>}
        <span>{runReadiness}</span>
      </div>
    </section>
    {(replaySelection || run?.snapshot.fixture_version) && <p className="research-replay-banner" data-testid="research-replay-banner" role="status">模拟数据 · 内置 600519 回放，仅用于研究功能验证。</p>}
    {apiError && <p className="research-error" role="alert">{apiError}</p>}
    {!run && <p className="research-start-hint">{snapshot ? `已冻结 ${snapshot.closed_bar_count} 根闭合 K 线，可开始分析。` : '选择标的并准备数据，开始一次研究。'}</p>}
    {run && <>
      <p className="run-context">本次使用：{run.model_provider_id} · {run.snapshot.provider_id} · {run.snapshot.instrument_id} · {run.snapshot.timeframe} · {run.snapshot.closed_bar_count > 0 ? `${run.snapshot.closed_bar_count} 根` : '已冻结输入'}</p>
      <nav className="research-actions" aria-label="研究结果视图">{([['result', '结论'], ['evidence', '依据'], ['progress', '过程'], ['data', '数据']] as const).map(([id, label]) => <button key={id} type="button" aria-pressed={view === id} onClick={() => setView(id)}>{label}</button>)}</nav>
      {view === 'result' && <section className="research-panel" aria-label="研究结论">
        <h3>{run.decision?.stance ?? (isRunning ? '分析进行中' : '研究尚无完整结论')}</h3>
        <p>{run.diagnosis?.market_structure}</p>
        {run.diagnosis && <dl className="research-facts"><div><dt>趋势</dt><dd>{run.diagnosis.trend.label}</dd></div><div><dt>波动</dt><dd>{run.diagnosis.volatility.label}</dd></div><div><dt>支撑 / 阻力</dt><dd>{run.diagnosis.key_levels.support} / {run.diagnosis.key_levels.resistance}</dd></div></dl>}
        {run.signal && <><h4>风险与观察条件 · {run.signal.status}</h4><dl className="research-facts"><div><dt>倾向</dt><dd>{run.signal.trade_action}</dd></div><div><dt>参考价</dt><dd>{run.signal.entry_price ?? '—'}</dd></div><div><dt>止损</dt><dd>{run.signal.stop_loss_price ?? '未设置（NO_STOP）'}</dd></div><div><dt>止盈</dt><dd>{run.signal.take_profits[0] ?? '—'}</dd></div><div><dt>风险预算</dt><dd>{run.signal.risk_budget.currency} {run.signal.risk_budget.amount}</dd></div></dl><p>{run.signal.status === 'observation_only' ? '仅供观察，当前来源不能进入订单路径。' : '研究信号尚未进入交易中台。'}</p></>}
        <button type="button" onClick={() => setView('evidence')}>查看分析依据</button>
      </section>}
      {(view === 'evidence' || view === 'progress') && <section className="research-panel">
        <nav className="research-actions" aria-label="分析阶段">{stageGroups.map(group => <button key={group.id} type="button" aria-pressed={activeStage === group.id} onClick={() => setActiveStage(group.id)}>{group.phase} · {group.title} · {stageStatus(group.id) === 'completed' ? '完成' : stageStatus(group.id) === 'running' ? '运行中' : '等待'}</button>)}</nav>
        {view === 'evidence' ? <section aria-label="可审计依据">{activeReasoningNodes.length ? <ol>{activeReasoningNodes.map(node => <li key={node.node_id}><strong>{node.question}</strong><p>{node.answer}</p><p>{node.reason}</p><small>{node.node_id} {node.bar_range}</small></li>)}</ol> : <p>阶段完成后显示经校验的分析依据。</p>}</section> : <>
          {streamWarning && <p role="status">{streamWarning}</p>}{truncated && <p>当前展示最近事件，完整记录保留在后端。</p>}
          <ol className="research-live-log">{activeStageEvents.map(event => <li key={event.event_id} data-event-id={event.event_id}><time>{new Date(event.timestamp).toLocaleTimeString('zh-CN')}</time><span>{streamLabel(event)}</span><p>{eventText(event)}</p></li>)}</ol>
        </>}
        <details><summary>技术详情</summary><button type="button" onClick={() => setLiveTurnTab('output')}>模型输出</button>{liveTurnTab === 'output' && <><p>{activeStageOutput ? 'VALIDATED' : isRunning ? 'STREAMING' : 'PARTIAL'}</p><pre>{activeModelOutput}</pre></>}
          <p>模型自报置信度：{activeStage === 'diagnosis' ? run.diagnosis?.confidence : run.decision?.confidence} / 100，非收益概率。</p>
          <p>模型能力：{JSON.stringify(displayedModelProvider?.capabilities ?? {})}</p>
          {visibleCapabilities.map(capability => <p key={capability.name}>{capability.name} · {toolDescription(capability)}</p>)}
        </details>
      </section>}
      {view === 'data' && <section className="research-panel"><h3>本次冻结输入</h3>
        {snapshotBarsState === 'ready' && snapshotBars.length ? <InteractiveCandlestickChart compact bars={snapshotBars} name={displayTarget} symbol={run.snapshot.instrument_id} timeframe={run.snapshot.timeframe} quoteCurrency={snapshotBars[0]?.price_currency ?? 'CNY'} /> : <p>{snapshotBarsState === 'failed' ? '快照图表读取失败，请重读本次运行。' : '正在读取冻结数据…'}</p>}
        <details><summary>数据证明</summary><pre>{JSON.stringify(run.snapshot, null, 2)}</pre></details>
      </section>}
    </>}
  </section>;
}
