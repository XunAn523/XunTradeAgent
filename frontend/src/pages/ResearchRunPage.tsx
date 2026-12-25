import { useEffect, useMemo, useRef, useState } from 'react';
import {
  Activity,
  Bot,
  CandlestickChart,
  Check,
  ChevronDown,
  CircleDashed,
  Database,
  Gauge,
  Play,
  RefreshCw,
  Search,
  ShieldAlert,
  Sparkles,
  Workflow,
} from 'lucide-react';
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
import PAWorkflowPanel from '../components/PAWorkflowPanel';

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

function modelCapabilityBadges(provider: AgentModelProvider | null): Array<{ label: string; title: string; tone: string }> {
  if (!provider?.capabilities) return [];
  const { streaming, tool_loop, visible_output } = provider.capabilities;
  return [
    {
      label: streaming === 'REQUIRED' ? 'SSE：必需' : streaming === 'SUPPORTED' ? 'SSE：支持' : '非流式',
      title: streaming === 'REQUIRED'
        ? '该模型网关只接受 SSE 流式请求；这不影响当前 API Token 的有效性。'
        : streaming === 'SUPPORTED' ? '该模型网关支持 SSE 流式输出。' : '该本地规则引擎不发起模型流式请求。',
      tone: streaming === 'REQUIRED' ? 'required' : streaming === 'NONE' ? 'muted' : 'supported',
    },
    {
      label: tool_loop === 'AVAILABLE' ? '工具循环：可用' : '工具：后端编排',
      title: tool_loop === 'AVAILABLE'
        ? '请求未强制 tool_choice:none。当前 MVP 的 market.snapshot 等工具仍由后端受审计编排执行。'
        : '当前规则引擎的工具调用由后端受审计编排执行。',
      tone: tool_loop === 'AVAILABLE' ? 'available' : 'muted',
    },
    {
      label: visible_output === 'STREAMED' ? '输出：流式' : '输出：完成后',
      title: visible_output === 'STREAMED' ? '模型可见的结构化输出会实时写入研究过程。' : '规则引擎在计算结束后写入可审计结果。',
      tone: visible_output === 'STREAMED' ? 'supported' : 'muted',
    },
  ];
}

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
  const [activeStage, setActiveStage] = useState<StageKey>('diagnosis');
  const [openTool, setOpenTool] = useState<string | null>(null);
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
  const [timeframe, setTimeframe] = useState<CanonicalTimeframe>('1d');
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
        setSource((current) => current || response.sources[0]?.provider_id || '');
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

  const sourceProfile = sourceProfiles.find((profile) => profile.provider_id === source) ?? null;
  const selectedModelProvider = modelProviders.find((provider) => provider.provider_id === selectedModelProviderId) ?? null;
  const displayedModelProvider = modelProviders.find((provider) => provider.provider_id === run?.model_provider_id)
    ?? selectedModelProvider;
  const displayedModelCapabilities = modelCapabilityBadges(displayedModelProvider);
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
    if (!snapshot) {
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
  }, [snapshot, requests]);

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

  const toolStatus = (toolName: string): ToolStatus => {
    if (toolName === 'market.snapshot' && snapshot) return 'completed';
    if (toolName === 'price-action-decision' && stageStatus(activeStage) === 'completed') return 'completed';
    if (isRunning && ((activeStage === 'diagnosis' && toolName === 'price-action-decision') || toolName === 'market.snapshot')) return 'running';
    return 'pending';
  };

  const resetInputState = () => {
    requests.cancel('snapshot'); requests.cancel('create-run'); requests.cancel('snapshot-bars');
    cancelRun();
    setRunningStage(null);
    setDataSnapshotState('ready');
    setSnapshot(null);
    setRun(null);
    setApiError(null);
  };

  const selectInstrument = (instrument: CatalogInstrument) => {
    setInstrumentId(instrument.instrument_id);
    setInstrumentSuggestionsOpen(false);
    setInstrumentQuery(`${formatInstrumentSymbol(instrument.symbol, instrument.venue_id)} · ${instrument.display_name}`);
    resetInputState();
  };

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
      setRun(response.run);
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

  return (
    <section className="research-page">
      <div className="execution-heading">
        <header className="route-title"><h2>Agent 研究</h2></header>
        <PAWorkflowPanel compact />
      </div>
      <div className="research-controlbar research-controlbar--page" aria-label="研究分析控制">
        <div className="research-controlbar__content">
          <label className="research-source-select">
            <Database size={14} />
            <select value={source} onChange={(event) => { setSource(event.target.value); setInstrumentId(''); setInstrumentQuery(''); setInstrumentSuggestionsOpen(false); resetInputState(); }} aria-label="研究数据来源" disabled={dataSnapshotState === 'loading'}>
              {sourceProfiles.length === 0 && <option value="">读取后端数据源…</option>}
              {sourceProfiles.map((profile) => <option key={profile.provider_id} value={profile.provider_id}>{profile.provider_id} · {profile.provider_id===replayCatalog?.provider_id ? '内置模拟数据' : profile.source_profile}</option>)}
            </select>
          </label>
          <label className="research-model-select" title="模型列表来自后端已配置凭据的 Provider；切换仅影响下一次分析。">
            <Sparkles size={14} />
            <span>模型</span>
            <select
              value={selectedModelProviderId}
              onChange={(event) => setSelectedModelProviderId(event.target.value)}
              aria-label="Agent 分析模型"
              disabled={isRunning || modelProviders.length === 0}
            >
              {modelProviders.length === 0 && <option value="">未发现已配置模型</option>}
              {modelProviders.map((provider) => (
                <option key={provider.provider_id} value={provider.provider_id}>
                  {provider.model ? `${provider.provider_id} · ${provider.model}` : provider.provider_id}
                </option>
              ))}
            </select>
          </label>
          <span className={`research-model-status${displayedModelProvider?.provider_id === 'deterministic' ? ' is-local' : ''}`} title={displayedModelProvider?.base_url ?? '后端模型状态'}>
            <i />
            {run?.model_provider_id ? `本次：${run.model_provider_id}` : displayedModelProvider ? `当前：${displayedModelProvider.provider_id}` : '模型目录加载中'}
          </span>
          {displayedModelCapabilities.length > 0 && (
            <div className="research-model-capabilities" aria-label="当前模型能力">
              {displayedModelCapabilities.map((capability) => (
                <span key={capability.label} className={`research-model-capability research-model-capability--${capability.tone}`} title={capability.title}>
                  {capability.label}
                </span>
              ))}
            </div>
          )}
          <div className="research-instrument-picker">
            <label className="research-instrument-input" title="搜索并选择可由当前数据源检索的股票标的">
              <Search size={14} />
              <input
                value={instrumentQuery}
                onFocus={() => { clearTimeout(blurTimer.current); setInstrumentSuggestionsOpen(true); }}
                onBlur={() => { clearTimeout(blurTimer.current); blurTimer.current = setTimeout(() => setInstrumentSuggestionsOpen(false), 120); }}
                onChange={(event) => {
                  setInstrumentQuery(event.target.value);
                  setInstrumentId('');
                  setInstrumentSuggestionsOpen(true);
                  resetInputState();
                }}
                onKeyDown={(event) => {
                  if (event.key !== 'Enter' || !instrumentSuggestions[0]) return;
                  event.preventDefault();
                  selectInstrument(instrumentSuggestions[0]);
                }}
                placeholder={replaySelection ? '搜索 600519 或模拟标的名称' : instrumentSearchProvider ? '搜索股票代码或名称' : '当前数据源不支持标的搜索'}
                aria-label="搜索并选择股票标的"
                aria-autocomplete="list"
                aria-expanded={instrumentSuggestionsOpen && instrumentSelectionEnabled}
                disabled={dataSnapshotState === 'loading' || !instrumentSelectionEnabled}
              />
            </label>
            {instrumentSuggestionsOpen && instrumentSelectionEnabled && instrumentQuery.trim() && <div className="research-instrument-suggestions" role="listbox" aria-label="股票模糊查询结果">
              {loadingInstrumentSuggestions ? <p>正在查询标的目录…</p> : instrumentSuggestions.length ? instrumentSuggestions.map((instrument) => <button key={instrument.instrument_id} type="button" role="option" onMouseDown={(event) => event.preventDefault()} onClick={() => selectInstrument(instrument)}>
                <strong>{formatInstrumentSymbol(instrument.symbol, instrument.venue_id)}</strong><span>{instrument.display_name}</span><small>{instrument.venue_id} · {instrument.quote_currency}</small>
              </button>) : <p>当前来源未找到匹配的股票标的。</p>}
            </div>}
          </div>
          <button type="button" className={`research-data-button${dataSnapshotState === 'validated' ? ' is-validated' : ''}`} onClick={validateSnapshot} disabled={dataSnapshotState === 'loading' || !sourceProfile} title="获取并验证当前数据快照">
            {dataSnapshotState === 'validated' ? <Check size={14} /> : <RefreshCw size={14} className={dataSnapshotState === 'loading' ? 'is-spinning' : ''} />}
            {dataSnapshotState === 'loading' ? '验证中' : dataSnapshotState === 'validated' ? '已验证' : '获取/验证'}
          </button>
          <div className="research-timeframes" aria-label="K线周期">
            {timeframes.map((item) => <button key={item} type="button" className={item === timeframe ? 'is-active' : ''} onClick={() => { setTimeframe(item); resetInputState(); }} disabled={dataSnapshotState === 'loading'}>{item}</button>)}
          </div>
          <label className={`research-bar-count-input${hasValidKlineCount ? '' : ' is-invalid'}`} title="输入需要获取的K线根数（1–5000）">
            <span>K线</span>
            <input type="number" min="1" max="5000" step="1" inputMode="numeric" value={klineCount} onChange={(event) => { setKlineCount(event.target.value); resetInputState(); }} aria-label="获取K线数量" aria-invalid={!hasValidKlineCount} disabled={dataSnapshotState === 'loading'} />
            <span>根</span>
          </label>
          <button data-tone="start" type="button" className="primary-button research-run-button" onClick={runAnalysis} disabled={!canStart} title={!snapshot ? '请先获取并验证数据' : !objective.trim() ? '请填写研究目标' : undefined}>
            {isRunning ? <CircleDashed size={15} /> : <Play size={15} />}
            {isRunning ? '分析中' : '开始分析'}
          </button>
          {hasUnresolvedRun && <button type="button" className="research-data-button" onClick={() => { if (run) { setApiError(null); void watchRun(run); } }}>重试读取进度</button>}
          <span className={`research-run-gate${canStart ? ' is-ready' : ''}`}>{runReadiness}</span>
        </div>
      </div>

      {replaySelection && <p className="research-replay-banner" data-testid="research-replay-banner" role="status">模拟数据 · 内置 600519 回放，仅用于研究功能验证。</p>}
      <div className="research-layout research-layout--workbench">
        <main className="research-analysis-pane">
          <header className="research-analysis-pane__header">
            <div><span className="eyebrow">ANALYSIS FLOW</span><strong>研究过程</strong></div>
            <div className="research-context-meter" title="后端快照状态">
              <span>快照</span>
              <i><b style={{ width: snapshot ? '100%' : '0%' }} /></i>
              <strong>{snapshot ? `${snapshot.closed_bar_count} 根已闭合` : '未获取'}</strong>
            </div>
          </header>

          <nav className="research-stage-rail" aria-label="分析阶段">
            {stageGroups.map((group, index) => {
              const status = stageStatus(group.id);
              const isActive = activeStage === group.id;
              return (
                <button key={group.id} type="button" className={`research-stage-tab research-stage-tab--${status}${isActive ? ' is-active' : ''}`} onClick={() => setActiveStage(group.id)}>
                  <span className="research-stage-tab__number">{status === 'completed' ? <Check size={14} /> : status === 'running' ? <CircleDashed size={14} /> : index + 1}</span>
                  <span><small>{group.phase}</small><strong>{group.title}</strong><em>{status === 'completed' ? '后端已归档' : status === 'running' ? '后端执行中' : '等待后端输入'}</em></span>
                  {index < stageGroups.length - 1 && <i className="research-stage-tab__line" />}
                </button>
              );
            })}
          </nav>

          <div className="research-stream">
            <section className={`research-stage-card${stageStatus(selectedGroup.id) === 'running' || activeReasoningNodes.length > 0 ? ' is-reasoning-focus' : ''}`}>
              <header>
                <div className="research-stage-card__icon"><Activity size={17} /></div>
                <div><span>{selectedGroup.phase} · {selectedGroup.title}</span><h3>{selectedGroup.subtitle}</h3></div>
                <span className={`research-stage-card__status research-stage-card__status--${stageStatus(selectedGroup.id)}`}>{stageStatus(selectedGroup.id) === 'completed' ? <><Check size={13} /> 已完成</> : stageStatus(selectedGroup.id) === 'running' ? <><CircleDashed size={13} /> 分析中</> : '等待执行'}</span>
              </header>

              {selectedGroup.id === 'diagnosis' ? (
                <div className="research-diagnosis-grid">
                  <article><span>趋势结构</span><strong>{run?.diagnosis?.trend.label ?? '—'}</strong><p>{run?.diagnosis?.market_structure ?? '完成快照验证并启动研究后显示。'}</p></article>
                  <article><span>波动状态</span><strong>{run?.diagnosis?.volatility.label ?? '—'}</strong><p>{run?.diagnosis ? `ATR 14：${run.diagnosis.volatility.atr_14}` : '仅以已闭合 K 线计算。'}</p></article>
                  <article><span>数据快照</span><strong>{snapshot ? `${snapshot.source_profile} · ${snapshot.replayability}` : '—'}</strong><p>{snapshot ? `${snapshot.provider_id} · ${snapshot.cache_state} · ${snapshot.quality_status}` : '尚未从后端获取。'}</p></article>
                </div>
              ) : (
                <div className="research-decision-brief">
                  <div><span>策略立场</span><strong>{run?.decision?.stance ?? '—'}</strong><p>{run ? '来自后端 Stage 2 决策记录。' : '尚未生成决策。'}</p></div>
                  <div><span>保护语义</span><strong>{run?.signal?.protection_mode ?? '—'}</strong><p>{run?.signal ? `止损字段：${run.signal.stop_loss_price ?? '未设置'}；止盈可选。` : '尚未生成信号。'}</p></div>
                </div>
              )}

              <section className="research-reasoning-card" aria-label="可审计分析过程">
                <header>
                  <span><Workflow size={14} /> 可审计分析过程</span>
                  <small>仅使用已闭合 K 线；展示模型显式输出与后端校验后的依据</small>
                </header>
                {activeReasoningNodes.length > 0 ? (
                  <div className="research-reasoning-list">
                    {activeReasoningNodes.map((node, index) => (
                      <article key={`${node.node_id}-${index}`}>
                        <span>{node.node_id}{node.bar_range ? ` · ${node.bar_range}` : ''}</span>
                        <strong>{node.question}</strong>
                        <p><b>结论</b>{node.answer}</p>
                        <p><b>依据</b>{node.reason}</p>
                      </article>
                    ))}
                  </div>
                ) : (
                  <p className="research-reasoning-card__empty">
                    {stageStatus(selectedGroup.id) === 'running' ? '正在等待本阶段模型/规则引擎返回可校验的分析依据…' : '完成本阶段后，将显示逐项证据、引用 K 线范围与决策理由。'}
                  </p>
                )}
                {activeStageOutput && (
                  <details className="research-structured-output">
                    <summary>查看本阶段完整结构化输出</summary>
                    <pre>{JSON.stringify(activeStageOutput, null, 2)}</pre>
                  </details>
                )}
              </section>

              <div className="research-tool-list">
                {visibleCapabilities.length === 0 && <p className="research-empty-state">正在读取后端能力目录，或当前阶段没有已注册工具。</p>}
                {visibleCapabilities.map((capability, index) => {
                  const status = toolStatus(capability.name);
                  const isOpen = openTool === capability.name;
                  return (
                    <article className={`research-tool-row research-tool-row--${status}`} key={capability.name}>
                      <button type="button" onClick={() => setOpenTool(isOpen ? null : capability.name)}>
                        <span className="research-tool-row__state">{status === 'completed' ? <Check size={13} /> : status === 'running' ? <CircleDashed size={13} /> : index + 1}</span>
                        <span className="research-tool-row__copy"><small>{capability.kind === 'skill' ? 'Skill' : 'MCP'}</small><strong>{capability.name}</strong></span>
                        <span className="research-tool-row__label">{capability.status === 'reserved' ? '预留' : '已注册'}</span>
                        <ChevronDown size={15} className={isOpen ? 'is-rotated' : ''} />
                      </button>
                      {isOpen && <p>{toolDescription(capability)}</p>}
                    </article>
                  );
                })}
              </div>
            </section>

            <div className="research-secondary-grid">
              <section className="research-kline-card research-kline-card--snapshot" aria-label="Agent 输入快照 K 线">
                <header>
                  <span><CandlestickChart size={15} /> 输入快照 K 线</span>
                  <small>{snapshot ? `${displayTarget} · ${snapshot.timeframe} · ${snapshot.closed_bar_count} 根已闭合` : '等待后端快照'}</small>
                </header>
                {!snapshot && <p className="research-empty-state">获取并验证数据后，显示本次 Agent 使用的真实规范 K 线。</p>}
                {snapshot && snapshotBarsState === 'loading' && <p className="research-empty-state">正在读取 Agent 输入快照中的 K 线…</p>}
                {snapshot && snapshotBarsState === 'failed' && <p className="research-empty-state">无法读取该 Agent 快照的 K 线；请重新获取并验证数据。</p>}
                {snapshot && snapshotBarsState === 'ready' && snapshotBars.length > 0 && <InteractiveCandlestickChart
                  compact
                  bars={snapshotBars}
                  name={displayTarget}
                  symbol={snapshot.instrument_id}
                  timeframe={snapshot.timeframe}
                  quoteCurrency={snapshotBars.at(-1)?.price_currency ?? 'CNY'}
                />}
              </section>

            <section className="research-live-turn-card" aria-label="Agent 实时分析回合">
              <header className="research-live-turn-card__header">
                <span><Bot size={15} /> Agent 实时分析回合</span>
                <small>{isRunning ? 'LIVE' : run ? run.state.toUpperCase() : 'WAITING'} · {selectedGroup.phase}</small>
              </header>
              <nav className="research-live-turn-tabs" aria-label="分析回合视图">
                <button type="button" className={liveTurnTab === 'progress' ? 'is-active' : ''} onClick={() => setLiveTurnTab('progress')}>运行过程</button>
                <button type="button" className={liveTurnTab === 'output' ? 'is-active' : ''} onClick={() => setLiveTurnTab('output')}>模型输出</button>
                <button type="button" className={liveTurnTab === 'evidence' ? 'is-active' : ''} onClick={() => setLiveTurnTab('evidence')}>可审计依据</button>
              </nav>
              <div className="research-live-turn-card__body">
                {streamWarning && <p role="status">{streamWarning}</p>}
                {truncated && <p role="status">当前显示最近的事件窗口；完整审计记录保留在后端。</p>}
                {liveTurnTab === 'progress' && <ol className="research-live-log" aria-live="polite">
                  {activeStageEvents.length === 0 && <li className="research-live-log__empty">创建回合后，这里会按后端真实事件显示快照、工具、模型阶段与校验状态。</li>}
                  {activeStageEvents.slice(-18).map((event) => <li key={event.event_id} data-event-id={event.event_id} className={`research-live-log__item research-live-log__item--${event.type}`}>
                    <time>{new Date(event.timestamp).toLocaleTimeString('zh-CN', { hour12: false })}</time>
                    <div><span>{streamLabel(event)}</span><p>{eventText(event)}</p></div>
                  </li>)}
                  {isRunning && <li className="research-live-log__item research-live-log__item--waiting"><time>LIVE</time><div><span>后端事件流</span><p>正在接收模型与工具的实时状态…</p></div></li>}
                </ol>}
                {liveTurnTab === 'output' && <div className="research-live-output">
                  <header><span>{selectedGroup.phase} · {selectedGroup.title}</span><small>{activeStageOutput ? 'VALIDATED' : activeModelOutput ? (isRunning ? 'STREAMING' : 'PARTIAL') : 'WAITING'}</small></header>
                  {activeModelOutput
                    ? <pre aria-live="polite">{activeModelOutput}</pre>
                    : <p>模型将以 SSE 连续返回本阶段的可见结构化输出；完成后会由后端做语义校验。</p>}
                </div>}
                {liveTurnTab === 'evidence' && <div className="research-live-evidence">
                  <header><span>已验证依据</span><small>不展示模型隐藏推理</small></header>
                  {activeReasoningNodes.length === 0
                    ? <p>阶段完成后，将显示经后端校验的结论、K 线引用范围和依据。</p>
                    : <ol>{activeReasoningNodes.map((node, index) => <li key={`${node.node_id}-${index}`}><span>{node.node_id}{node.bar_range ? ` · ${node.bar_range}` : ''}</span><strong>{node.question}</strong><p>{node.answer}</p><small>{node.reason}</small></li>)}</ol>}
                </div>}
              </div>
            </section>
            </div>
          </div>

          <section className="research-composer" aria-label="研究目标">
            <textarea value={objective} onChange={(event) => setObjective(event.target.value)} placeholder="输入本次研究目标；将随创建回合请求提交到后端" rows={1} />
            <div><span>目标会写入后端研究回合；每次新分析会产生独立的审计记录。</span></div>
          </section>
        </main>

        <aside className="decision-pane decision-pane--workbench">
          <header className="decision-pane__header"><div><span className="eyebrow">DECISION REVIEW</span><strong>决策审阅</strong></div><span className={run ? 'status-chip status-chip--success' : 'status-chip'}>{run && <Check size={13} />} {run?.signal?.status === 'observation_only' ? '观察性' : run ? '可审阅' : '待分析'}</span></header>
          <section className="decision-score-card"><div><span>市场诊断置信度</span><strong>{run?.diagnosis?.confidence ?? '—'}<small>/100</small></strong></div><div><span>交易决策置信度</span><strong>{run?.decision?.confidence ?? '—'}<small>/100</small></strong></div></section>
          <section className="decision-diagnosis-card"><header><Gauge size={15} /><span>市场诊断摘要</span></header><dl><div><dt>方向</dt><dd className={run?.diagnosis?.trend.direction === 'BEARISH' ? 'is-loss' : 'is-profit'}>{run?.diagnosis?.trend.label ?? '—'}</dd></div><div><dt>支撑</dt><dd>{run?.diagnosis?.key_levels.support ?? '—'}</dd></div><div><dt>波动</dt><dd>{run?.diagnosis?.volatility.label ?? '—'}</dd></div></dl></section>
          <section className="decision-trace-card"><header><Workflow size={15} /><span>准入路径</span></header>{run?.decision?.decision_trace?.length ? run.decision.decision_trace.slice(-4).map((node, index, nodes) => <div className="decision-trace-node" key={`${node.node_id}-${index}`}><span>{node.node_id}</span><strong>{node.question} · {node.answer}</strong>{index < nodes.length - 1 && <i />}</div>) : <p className="research-empty-state">尚未生成后端决策树。</p>}</section>
          <section className="standard-signal-card"><header><span><Sparkles size={14} /> 标准 TradeSignal</span><small>{run?.signal?.status ?? '未生成'}</small></header><div className="standard-signal-card__direction"><span>倾向</span><strong>{run?.signal?.trade_action ?? '—'}</strong></div><dl><div><dt>标的</dt><dd>{run?.signal?.instrument_id ?? '—'}</dd></div><div><dt>入场参考</dt><dd>{run?.signal?.entry_price ?? '—'}</dd></div><div><dt>止损价格</dt><dd className="is-loss">{run?.signal ? run.signal.stop_loss_price ?? '未设置（NO_STOP）' : '—'}</dd></div><div><dt>止盈价格</dt><dd>{run?.signal?.take_profits?.[0] ?? '—'} <small>可选</small></dd></div></dl></section>
          <div className="audit-card"><ShieldAlert size={17} /><div><strong>{run?.signal ? `风险预算 ${run.signal.risk_budget.currency} ${run.signal.risk_budget.amount}` : '未创建信号'}</strong><p>{apiError ?? (run?.signal?.status === 'observation_only' ? '该实时来源仅支持观察性分析，订单路径已禁用。' : run ? '研究信号尚未进入交易中台。' : '等待后端快照与研究回合。')}</p></div></div>
        </aside>
      </div>
    </section>
  );
}
