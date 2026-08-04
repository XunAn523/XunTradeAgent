import { type FormEvent, useMemo, useState } from 'react';
import {
  Activity,
  ArrowRight,
  Bot,
  Check,
  ChevronDown,
  CircleDashed,
  Database,
  FileSearch2,
  Gauge,
  Play,
  RefreshCw,
  SendHorizontal,
  ShieldAlert,
  Sparkles,
  Workflow,
} from 'lucide-react';
import { useNavigate } from 'react-router-dom';
import { demoStages } from '../demo/data';
import {
  type AgentRun,
  type AnalysisSnapshot,
  createAgentRun,
  createAnalysisSnapshot,
} from '../services/agentApi';
import './pages.css';
import './research-workbench.css';
import './research-data-actions.css';

type Message = { role: 'user' | 'agent'; text: string; type?: 'tool' | 'summary' };
type StageKey = 'diagnosis' | 'decision';
type DataSnapshotState = 'ready' | 'loading' | 'validated';

const stageGroups: Array<{
  id: StageKey;
  phase: string;
  title: string;
  subtitle: string;
  steps: number[];
}> = [
  { id: 'diagnosis', phase: '阶段一', title: '市场诊断', subtitle: '先建立可审阅的市场事实', steps: [0, 1] },
  { id: 'decision', phase: '阶段二', title: '交易决策', subtitle: '再构造受风控约束的信号', steps: [2, 3] },
];

const initialMessages: Message[] = [
  { role: 'user', text: '评估贵州茅台的日线趋势、关键风险位和可观察条件。' },
  { role: 'agent', text: '研究工作台先固化市场快照和因子信号，再将结构、风险与条件整理为可审阅的 Paper 信号；不会创建真实订单。', type: 'summary' },
];

const timeframes = ['1m', '5m', '15m', '1h', '4h', '1d'];

export default function ResearchRunPage() {
  const [messages, setMessages] = useState<Message[]>(initialMessages);
  const [input, setInput] = useState('');
  const [runningStage, setRunningStage] = useState<number | null>(null);
  const [activeStage, setActiveStage] = useState<StageKey>('decision');
  const [openTool, setOpenTool] = useState<number | null>(null);
  const [source, setSource] = useState('eastmoney_public');
  const [timeframe, setTimeframe] = useState('1d');
  const [klineCount, setKlineCount] = useState('300');
  const [dataSnapshotState, setDataSnapshotState] = useState<DataSnapshotState>('ready');
  const [snapshot, setSnapshot] = useState<AnalysisSnapshot | null>(null);
  const [run, setRun] = useState<AgentRun | null>(null);
  const [apiError, setApiError] = useState<string | null>(null);
  const navigate = useNavigate();

  const isRunning = runningStage !== null;
  const parsedKlineCount = Number(klineCount);
  const hasValidKlineCount = Number.isInteger(parsedKlineCount) && parsedKlineCount >= 1 && parsedKlineCount <= 500;
  const klineCountLabel = hasValidKlineCount ? `${klineCount} 根` : '数量待填写';
  const stageStatuses = useMemo(() => demoStages.map((_, index) => {
    if (run?.state === 'completed') return 'completed';
    if (runningStage === null) return 'pending';
    if (index < runningStage) return 'completed';
    if (index === runningStage) return 'running';
    return 'pending';
  }), [run?.state, runningStage]);
  const groupStatus = (group: typeof stageGroups[number]) => {
    const statuses = group.steps.map((index) => stageStatuses[index]);
    if (statuses.every((status) => status === 'completed')) return 'completed';
    if (statuses.includes('running')) return 'running';
    return 'pending';
  };

  const runAnalysis = async () => {
    if (isRunning) return;
    if (dataSnapshotState !== 'validated' || !snapshot) {
      setActiveStage('diagnosis');
      setMessages((current) => [...current, {
        role: 'agent',
        text: '开始研究前，请先完成当前数据源、标的与周期的获取和验证。',
        type: 'summary',
      }]);
      return;
    }
    setRunningStage(0);
    setActiveStage('diagnosis');
    setApiError(null);
    try {
      const response = await createAgentRun('local-default', {
        mode: 'research',
        thread_id: 'agent-research-01',
        snapshot_id: snapshot.snapshot_id,
        snapshot_hash: snapshot.snapshot_hash,
        objective: messages.find((message) => message.role === 'user')?.text ?? '评估趋势、关键风险位和可观察条件。',
        parent_run_id: run?.run_id ?? null,
        idempotency_key: crypto.randomUUID(),
      });
      setRunningStage(2);
      setActiveStage('decision');
      setRun(response.run);
      const signal = response.run.signal;
      setMessages((current) => [...current,
        { role: 'agent', text: 'market.snapshot、Stage 1 市场诊断与 Stage 2 交易决策已由后端执行并归档。', type: 'tool' },
        { role: 'agent', text: signal?.status === 'observation_only'
          ? '东财实时增量分析已完成：结论为观察性信号，不会创建 Paper 意图或订单。'
          : '受控回放研究已完成：结果为非可执行研究信号，仍未连接 Broker。', type: 'summary' },
      ]);
    } catch (error) {
      const message = error instanceof Error ? error.message : 'Agent 分析请求失败。';
      setApiError(message);
      setMessages((current) => [...current, { role: 'agent', text: message, type: 'summary' }]);
    } finally {
      setRunningStage(null);
    }
  };

  const sourceLabel = source === 'eastmoney_public' ? '东方财富 A股实时观察源' : source === 'parquet_replay' ? 'Parquet 回放 fixture' : '多市场 Provider 抽象';
  const validateSnapshot = async () => {
    if (dataSnapshotState === 'loading') return;
    if (!hasValidKlineCount) {
      setActiveStage('diagnosis');
      setMessages((current) => [...current, {
        role: 'agent',
        text: '请填写 1–500 的整数作为需要获取的 K 线数量，再执行数据获取 / 验证。',
        type: 'summary',
      }]);
      return;
    }
    setDataSnapshotState('loading');
    setActiveStage('diagnosis');
    setApiError(null);
    try {
      const response = await createAnalysisSnapshot({
        provider_id: source,
        instrument_id: 'EQUITY:CN.SSE:600519',
        timeframe: timeframe as AnalysisSnapshot['timeframe'],
        bar_limit: parsedKlineCount,
        include_forming_context: true,
        refresh: source === 'eastmoney_public',
      });
      setSnapshot(response.snapshot);
      setRun(null);
      setDataSnapshotState('validated');
      setMessages((current) => [...current, {
        role: 'agent',
        text: `market.snapshot 已获取并验证：${sourceLabel} · 600519.SH · ${timeframe} · ${response.snapshot.closed_bar_count} 根已闭合 K线 · ${response.snapshot.source_profile}。`,
        type: 'tool',
      }]);
    } catch (error) {
      const message = error instanceof Error ? error.message : '数据获取或验证失败。';
      setApiError(message);
      setDataSnapshotState('ready');
      setMessages((current) => [...current, { role: 'agent', text: message, type: 'summary' }]);
    }
  };

  const changeSource = (nextSource: string) => {
    setSource(nextSource);
    setDataSnapshotState('ready');
    setSnapshot(null);
    setRun(null);
  };

  const changeTimeframe = (nextTimeframe: string) => {
    setTimeframe(nextTimeframe);
    setDataSnapshotState('ready');
    setSnapshot(null);
    setRun(null);
  };

  const changeKlineCount = (nextCount: string) => {
    setKlineCount(nextCount);
    setDataSnapshotState('ready');
    setSnapshot(null);
    setRun(null);
  };

  const sendMessage = (event: FormEvent) => {
    event.preventDefault();
    const trimmed = input.trim();
    if (!trimmed) return;
    setMessages((current) => [...current, { role: 'user', text: trimmed }]);
    setInput('');
  };

  const selectedGroup = stageGroups.find((group) => group.id === activeStage)!;

  return (
    <section className="research-page">
      <header className="research-runbar research-runbar--workbench">
        <div className="research-runbar__title">
          <span className="eyebrow">AGENT RESEARCH · THREAD 01</span>
          <h2>贵州茅台 <span>600519.SH · {timeframe}</span></h2>
        </div>
        <div className="research-controlbar" aria-label="研究分析控制">
          <label className="research-source-select">
            <Database size={14} />
            <select value={source} onChange={(event) => changeSource(event.target.value)} aria-label="研究数据来源" disabled={dataSnapshotState === 'loading'}>
              <option value="eastmoney_public">东财 · 实时观察</option>
              <option value="parquet_replay">Parquet 回放 · 可重放</option>
            </select>
          </label>
          <button type="button" className={`research-data-button${dataSnapshotState === 'validated' ? ' is-validated' : ''}`} onClick={validateSnapshot} disabled={dataSnapshotState === 'loading'} title="获取并验证当前数据快照">
            {dataSnapshotState === 'validated' ? <Check size={14} /> : <RefreshCw size={14} className={dataSnapshotState === 'loading' ? 'is-spinning' : ''} />}
            {dataSnapshotState === 'loading' ? '验证中' : dataSnapshotState === 'validated' ? '已验证' : '获取/验证'}
          </button>
          <div className="research-timeframes" aria-label="K线周期">
            {timeframes.map((item) => <button key={item} type="button" className={item === timeframe ? 'is-active' : ''} onClick={() => changeTimeframe(item)} disabled={dataSnapshotState === 'loading'}>{item}</button>)}
          </div>
          <label className={`research-bar-count-input${hasValidKlineCount ? '' : ' is-invalid'}`} title="输入需要获取的K线根数（1–500）">
            <span>K线</span>
            <input type="number" min="1" max="500" step="1" inputMode="numeric" value={klineCount} onChange={(event) => changeKlineCount(event.target.value)} aria-label="获取K线数量" aria-invalid={!hasValidKlineCount} disabled={dataSnapshotState === 'loading'} />
            <span>根</span>
          </label>
          <button type="button" className="primary-button research-run-button" onClick={runAnalysis} disabled={isRunning || dataSnapshotState === 'loading'} title={dataSnapshotState === 'ready' ? '请先获取并验证数据' : undefined}>
            {isRunning ? <CircleDashed size={15} /> : <Play size={15} />}
            {isRunning ? '分析中' : '开始分析'}
          </button>
        </div>
      </header>

      <div className="research-layout research-layout--workbench">
        <main className="research-analysis-pane">
          <header className="research-analysis-pane__header">
            <div>
              <span className="eyebrow">ANALYSIS FLOW</span>
              <strong>研究过程</strong>
            </div>
            <div className="research-context-meter" title="演示上下文使用量">
              <span>上下文</span>
              <i><b style={{ width: isRunning ? '52%' : '68%' }} /></i>
              <strong>{isRunning ? '4.1k' : '5.4k'} / 8k</strong>
            </div>
          </header>

          <nav className="research-stage-rail" aria-label="分析阶段">
            {stageGroups.map((group, index) => {
              const status = groupStatus(group);
              const isActive = activeStage === group.id;
              return (
                <button key={group.id} type="button" className={`research-stage-tab research-stage-tab--${status}${isActive ? ' is-active' : ''}`} onClick={() => setActiveStage(group.id)}>
                  <span className="research-stage-tab__number">{status === 'completed' ? <Check size={14} /> : status === 'running' ? <CircleDashed size={14} /> : index + 1}</span>
                  <span>
                    <small>{group.phase}</small>
                    <strong>{group.title}</strong>
                    <em>{status === 'completed' ? '已归档，可审阅' : status === 'running' ? '正在分析' : '等待上游事实'}</em>
                  </span>
                  {index < stageGroups.length - 1 && <i className="research-stage-tab__line" />}
                </button>
              );
            })}
          </nav>

          <div className="research-stream">
            <section className="research-stage-card">
              <header>
                <div className="research-stage-card__icon"><Activity size={17} /></div>
                <div>
                  <span>{selectedGroup.phase} · {selectedGroup.title}</span>
                  <h3>{selectedGroup.subtitle}</h3>
                </div>
                <span className={`research-stage-card__status research-stage-card__status--${groupStatus(selectedGroup)}`}>
                  {groupStatus(selectedGroup) === 'completed' ? <><Check size={13} /> 已完成</> : groupStatus(selectedGroup) === 'running' ? <><CircleDashed size={13} /> 分析中</> : '等待执行'}
                </span>
              </header>

              {selectedGroup.id === 'diagnosis' ? (
                <div className="research-diagnosis-grid">
                  <article><span>趋势结构</span><strong>{run?.diagnosis?.trend.label ?? '等待后端诊断'}</strong><p>{run?.diagnosis?.market_structure ?? '完成快照验证后，将由 PA 两阶段引擎计算 EMA 结构。'}</p></article>
                  <article><span>波动状态</span><strong>{run?.diagnosis?.volatility.label ?? '等待计算'}</strong><p>{run?.diagnosis ? `ATR 14：${run.diagnosis.volatility.atr_14}` : '仅使用已闭合 K 线计算正式诊断。'}</p></article>
                  <article><span>数据快照</span><strong>{dataSnapshotState === 'validated' ? `${snapshot?.source_profile ?? '已验证'} · ${snapshot?.replayability ?? ''}` : dataSnapshotState === 'loading' ? '正在验证' : '等待获取 / 验证'}</strong><p>{sourceLabel} · {timeframe} · {snapshot?.closed_bar_count ? `${snapshot.closed_bar_count} 根已闭合` : klineCountLabel}</p></article>
                </div>
              ) : (
                <div className="research-decision-brief">
                  <div><span>策略立场</span><strong>{run?.decision?.stance ?? '等待 Stage 1 完成'}</strong><p>后端只生成非可执行信号，不产生真实下单请求。</p></div>
                  <div><span>风险前置条件</span><strong>{run?.signal?.protection_mode === 'NO_STOP' ? '无保护止损' : '止损字段已具备'}</strong><p>止损字段必有且可为空；止盈可选，均由后端标准信号输出。</p></div>
                </div>
              )}

              <div className="research-tool-list">
                {selectedGroup.steps.map((stageIndex) => {
                  const stage = demoStages[stageIndex];
                  const status = stageStatuses[stageIndex];
                  const isOpen = openTool === stageIndex;
                  return (
                    <article className={`research-tool-row research-tool-row--${status}`} key={stage.tool}>
                      <button type="button" onClick={() => setOpenTool(isOpen ? null : stageIndex)}>
                        <span className="research-tool-row__state">{status === 'completed' ? <Check size={13} /> : status === 'running' ? <CircleDashed size={13} /> : stageIndex + 1}</span>
                        <span className="research-tool-row__copy"><small>Skill / MCP</small><strong>{stage.tool}</strong></span>
                        <span className="research-tool-row__label">{stage.label}</span>
                        <ChevronDown size={15} className={isOpen ? 'is-rotated' : ''} />
                      </button>
                      {isOpen && <p>{stage.detail} 后端会将工具、阶段和结果摘要写入可重放事件流。</p>}
                    </article>
                  );
                })}
              </div>
            </section>

            <section className="research-activity-card">
              <header><span><Bot size={15} /> 本回合记录</span><small>{messages.length} 条研究消息</small></header>
              <div className="research-activity-card__messages">
                {messages.slice(-4).map((message, index) => <article className={`message message--${message.role}`} key={`${message.role}-${index}`}>
                  <div className="message__avatar">{message.role === 'agent' ? <Bot size={15} /> : 'YU'}</div>
                  <div className={`message__body${message.type === 'tool' ? ' message__body--tool' : ''}`}>
                    {message.type === 'tool' && <span className="message__tool-label"><FileSearch2 size={13} /> Skill / MCP 演示事件</span>}
                    <p>{message.text}</p>
                  </div>
                </article>)}
                {isRunning && <article className="message message--agent"><div className="message__avatar"><Bot size={15} /></div><div className="message__body message__body--loading"><span /><span /><span /> 正在执行后端两阶段分析</div></article>}
              </div>
            </section>
          </div>

          <form className="research-composer" onSubmit={sendMessage}>
            <textarea value={input} onChange={(event) => setInput(event.target.value)} placeholder="补充研究条件（将用于下一次增量研究）" rows={2} />
            <div><span>当前回合已归档；补充内容不会创建订单</span><button type="submit" className="send-button" aria-label="添加研究记录"><SendHorizontal size={16} /></button></div>
          </form>
        </main>

        <aside className="decision-pane decision-pane--workbench">
          <header className="decision-pane__header">
            <div><span className="eyebrow">DECISION REVIEW</span><strong>决策审阅</strong></div>
            <span className="status-chip status-chip--success"><Check size={13} /> {run?.signal?.status === 'observation_only' ? '观察性' : run ? '可审阅' : '待分析'}</span>
          </header>
          <section className="decision-score-card">
            <div><span>市场诊断置信度</span><strong>{run?.diagnosis?.confidence ?? '—'}<small>/100</small></strong></div>
            <div><span>交易决策置信度</span><strong>{run?.decision?.confidence ?? '—'}<small>/100</small></strong></div>
          </section>
          <section className="decision-diagnosis-card">
            <header><Gauge size={15} /><span>市场诊断摘要</span></header>
            <dl><div><dt>方向</dt><dd className={run?.diagnosis?.trend.direction === 'BEARISH' ? 'is-loss' : 'is-profit'}>{run?.diagnosis?.trend.label ?? '—'}</dd></div><div><dt>支撑</dt><dd>{run?.diagnosis?.key_levels.support ?? '—'}</dd></div><div><dt>波动</dt><dd>{run?.diagnosis?.volatility.label ?? '—'}</dd></div></dl>
          </section>
          <section className="decision-trace-card">
            <header><Workflow size={15} /><span>准入路径</span></header>
            {(run?.decision?.decision_trace ?? [
              { node_id: '1', question: '等待快照验证', answer: '—', reason: '' },
              { node_id: '2', question: '等待 Stage 1 市场诊断', answer: '—', reason: '' },
              { node_id: '3', question: '等待 Stage 2 交易决策', answer: '—', reason: '' },
            ]).slice(-4).map((node, index, nodes) => <div className="decision-trace-node" key={`${node.node_id}-${index}`}><span>{node.node_id}</span><strong>{node.question} · {node.answer}</strong>{index < nodes.length - 1 && <i />}</div>)}
          </section>
          <section className="standard-signal-card">
            <header><span><Sparkles size={14} /> 标准 TradeSignal</span><small>{run?.signal?.status === 'observation_only' ? 'Observation only' : 'Research only'}</small></header>
            <div className="standard-signal-card__direction"><span>倾向</span><strong>{run?.signal?.trade_action ?? 'NO_TRADE'}</strong></div>
            <dl>
              <div><dt>标的</dt><dd>{run?.signal?.instrument_id ?? '600519.SH'}</dd></div><div><dt>入场参考</dt><dd>{run?.signal?.entry_price ?? '—'}</dd></div>
              <div><dt>止损价格</dt><dd className="is-loss">{run?.signal?.stop_loss_price ?? '无保护止损'}</dd></div><div><dt>止盈价格</dt><dd>{run?.signal?.take_profits?.[0] ?? '—'} <small>可选</small></dd></div>
            </dl>
          </section>
          <div className="audit-card"><ShieldAlert size={17} /><div><strong>风险预算 {run?.signal ? `${run.signal.risk_budget.currency} ${run.signal.risk_budget.amount}` : '—'}</strong><p>{apiError ?? (run?.signal?.status === 'observation_only' ? '东财结果仅用于实时观察，不会创建 Paper 意图。' : '信号仍需交易中台预检；未连接 Broker。')}</p></div></div>
          <button type="button" className="secondary-button secondary-button--wide" onClick={() => navigate('/paper')}>查看 Paper 审计 <ArrowRight size={15} /></button>
        </aside>
      </div>
    </section>
  );
}
