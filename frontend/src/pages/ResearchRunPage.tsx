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
  const [source, setSource] = useState('eastmoney');
  const [timeframe, setTimeframe] = useState('1d');
  const [klineCount, setKlineCount] = useState('300');
  const [dataSnapshotState, setDataSnapshotState] = useState<DataSnapshotState>('validated');
  const navigate = useNavigate();

  const isRunning = runningStage !== null;
  const parsedKlineCount = Number(klineCount);
  const hasValidKlineCount = Number.isInteger(parsedKlineCount) && parsedKlineCount >= 1 && parsedKlineCount <= 5000;
  const klineCountLabel = hasValidKlineCount ? `${klineCount} 根` : '数量待填写';
  const stageStatuses = useMemo(() => demoStages.map((_, index) => {
    if (runningStage === null) return 'completed';
    if (index < runningStage) return 'completed';
    if (index === runningStage) return 'running';
    return 'pending';
  }), [runningStage]);
  const groupStatus = (group: typeof stageGroups[number]) => {
    const statuses = group.steps.map((index) => stageStatuses[index]);
    if (statuses.every((status) => status === 'completed')) return 'completed';
    if (statuses.includes('running')) return 'running';
    return 'pending';
  };

  const playDemo = () => {
    if (isRunning) return;
    if (dataSnapshotState !== 'validated') {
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
    demoStages.forEach((stage, index) => {
      window.setTimeout(() => {
        setRunningStage(index + 1 < demoStages.length ? index + 1 : null);
        if (index === 2) setActiveStage('decision');
        setMessages((current) => [...current, {
          role: 'agent',
          text: `${stage.tool} 已完成：${stage.detail}`,
          type: 'tool',
        }]);
      }, 740 * (index + 1));
    });
    window.setTimeout(() => setMessages((current) => [...current, {
      role: 'agent',
      text: '本地演示结论：趋势仍偏上行，但只有止损边界、风险预算与人工审批均满足时，才可生成 Paper 交易意图。',
      type: 'summary',
    }]), 740 * (demoStages.length + 1));
  };

  const sourceLabel = source === 'eastmoney' ? '东方财富 A股 Provider' : source === 'fixture' ? '本地 fixture Provider' : '多市场 Provider 抽象';
  const validateSnapshot = () => {
    if (dataSnapshotState === 'loading') return;
    if (!hasValidKlineCount) {
      setActiveStage('diagnosis');
      setMessages((current) => [...current, {
        role: 'agent',
        text: '请填写 1–5000 的整数作为需要获取的 K 线数量，再执行数据获取 / 验证。',
        type: 'summary',
      }]);
      return;
    }
    setDataSnapshotState('loading');
    setActiveStage('diagnosis');
    window.setTimeout(() => {
      setDataSnapshotState('validated');
      setMessages((current) => [...current, {
        role: 'agent',
        text: `market.snapshot 已获取并验证：${sourceLabel} · 600519.SH · ${timeframe} · ${klineCountLabel}。已检查标的标识、周期、OHLCV 字段与快照时间。`,
        type: 'tool',
      }]);
    }, 820);
  };

  const changeSource = (nextSource: string) => {
    setSource(nextSource);
    setDataSnapshotState('ready');
  };

  const changeTimeframe = (nextTimeframe: string) => {
    setTimeframe(nextTimeframe);
    setDataSnapshotState('ready');
  };

  const changeKlineCount = (nextCount: string) => {
    setKlineCount(nextCount);
    setDataSnapshotState('ready');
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
              <option value="eastmoney">东财</option>
              <option value="fixture">本地演示快照</option>
              <option value="reserved">其他市场 · Provider 预留</option>
            </select>
          </label>
          <button type="button" className={`research-data-button${dataSnapshotState === 'validated' ? ' is-validated' : ''}`} onClick={validateSnapshot} disabled={dataSnapshotState === 'loading'} title="获取并验证当前数据快照">
            {dataSnapshotState === 'validated' ? <Check size={14} /> : <RefreshCw size={14} className={dataSnapshotState === 'loading' ? 'is-spinning' : ''} />}
            {dataSnapshotState === 'loading' ? '验证中' : dataSnapshotState === 'validated' ? '已验证' : '获取/验证'}
          </button>
          <div className="research-timeframes" aria-label="K线周期">
            {timeframes.map((item) => <button key={item} type="button" className={item === timeframe ? 'is-active' : ''} onClick={() => changeTimeframe(item)} disabled={dataSnapshotState === 'loading'}>{item}</button>)}
          </div>
          <label className={`research-bar-count-input${hasValidKlineCount ? '' : ' is-invalid'}`} title="输入需要获取的K线根数（1–5000）">
            <span>K线</span>
            <input type="number" min="1" max="5000" step="1" inputMode="numeric" value={klineCount} onChange={(event) => changeKlineCount(event.target.value)} aria-label="获取K线数量" aria-invalid={!hasValidKlineCount} disabled={dataSnapshotState === 'loading'} />
            <span>根</span>
          </label>
          <button type="button" className="primary-button research-run-button" onClick={playDemo} disabled={isRunning || dataSnapshotState === 'loading'} title={dataSnapshotState === 'ready' ? '请先获取并验证数据' : undefined}>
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
                  <article><span>趋势结构</span><strong>高低点抬升</strong><p>EMA 6 高于 EMA 20，日线结构仍完整。</p></article>
                  <article><span>波动状态</span><strong>中等偏低</strong><p>ATR 收敛，价格在近期成交密集区上沿。</p></article>
                  <article><span>数据快照</span><strong>{dataSnapshotState === 'validated' ? '已验证 · 可追溯' : dataSnapshotState === 'loading' ? '正在验证' : '等待获取 / 验证'}</strong><p>{sourceLabel} · {timeframe} · {klineCountLabel}</p></article>
                </div>
              ) : (
                <div className="research-decision-brief">
                  <div><span>策略立场</span><strong>观察后偏多</strong><p>未满足条件时保持空仓，不产生真实下单请求。</p></div>
                  <div><span>风险前置条件</span><strong>止损必须存在</strong><p>止盈可选；所有字段仅映射到标准 Paper 信号。</p></div>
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
                      {isOpen && <p>{stage.detail} 此处仅展示工具输入与返回摘要的承载位置，不调用后端服务。</p>}
                    </article>
                  );
                })}
              </div>
            </section>

            <section className="research-activity-card">
              <header><span><Bot size={15} /> 本回合记录</span><small>{messages.length} 条本地消息</small></header>
              <div className="research-activity-card__messages">
                {messages.slice(-4).map((message, index) => <article className={`message message--${message.role}`} key={`${message.role}-${index}`}>
                  <div className="message__avatar">{message.role === 'agent' ? <Bot size={15} /> : 'YU'}</div>
                  <div className={`message__body${message.type === 'tool' ? ' message__body--tool' : ''}`}>
                    {message.type === 'tool' && <span className="message__tool-label"><FileSearch2 size={13} /> Skill / MCP 演示事件</span>}
                    <p>{message.text}</p>
                  </div>
                </article>)}
                {isRunning && <article className="message message--agent"><div className="message__avatar"><Bot size={15} /></div><div className="message__body message__body--loading"><span /><span /><span /> 正在播放本地分析过程</div></article>}
              </div>
            </section>
          </div>

          <form className="research-composer" onSubmit={sendMessage}>
            <textarea value={input} onChange={(event) => setInput(event.target.value)} placeholder="补充研究条件（仅添加本地记录）" rows={2} />
            <div><span>不会发送到服务端，也不会创建订单</span><button type="submit" className="send-button" aria-label="添加本地研究记录"><SendHorizontal size={16} /></button></div>
          </form>
        </main>

        <aside className="decision-pane decision-pane--workbench">
          <header className="decision-pane__header">
            <div><span className="eyebrow">DECISION REVIEW</span><strong>决策审阅</strong></div>
            <span className="status-chip status-chip--success"><Check size={13} /> 可审阅</span>
          </header>
          <section className="decision-score-card">
            <div><span>市场诊断置信度</span><strong>72<small>/100</small></strong></div>
            <div><span>交易决策置信度</span><strong>68<small>/100</small></strong></div>
          </section>
          <section className="decision-diagnosis-card">
            <header><Gauge size={15} /><span>市场诊断摘要</span></header>
            <dl><div><dt>方向</dt><dd className="is-profit">偏多</dd></div><div><dt>周期位置</dt><dd>趋势延续</dd></div><div><dt>市场状态</dt><dd>正常波动</dd></div></dl>
          </section>
          <section className="decision-trace-card">
            <header><Workflow size={15} /><span>准入路径</span></header>
            {['结构成立', '因子确认', '风控可计算', '生成 Paper 意图'].map((node, index) => <div className="decision-trace-node" key={node}><span>{index + 1}</span><strong>{node}</strong>{index < 3 && <i />}</div>)}
          </section>
          <section className="standard-signal-card">
            <header><span><Sparkles size={14} /> 标准 TradeSignal</span><small>Paper only</small></header>
            <div className="standard-signal-card__direction"><span>倾向</span><strong>ENTER_LONG</strong></div>
            <dl>
              <div><dt>标的</dt><dd>600519.SH</dd></div><div><dt>入场参考</dt><dd>778.03</dd></div>
              <div><dt>止损价格</dt><dd className="is-loss">748.00</dd></div><div><dt>止盈价格</dt><dd>790.00 <small>可选</small></dd></div>
            </dl>
          </section>
          <div className="audit-card"><ShieldAlert size={17} /><div><strong>风险预算 ¥2,000</strong><p>止损字段已具备；仍需人工审批，未连接 Broker。</p></div></div>
          <button type="button" className="secondary-button secondary-button--wide" onClick={() => navigate('/paper')}>查看 Paper 审计 <ArrowRight size={15} /></button>
        </aside>
      </div>
    </section>
  );
}
