import { useEffect, useLayoutEffect, useRef, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { ArrowUp, ArrowUpRight, BookOpen, Brain, ChartCandlestick, Check, ChevronDown, FlaskConical,
  History, ListChecks, LoaderCircle, PanelLeft, Plus, RefreshCw, SlidersHorizontal, Sparkles,
  Square, Star, X } from 'lucide-react';
import { ask, history, listThreads, type ChatTool, type Citation, type Folder, type Thread, type Turn } from '../services/chat';
import { validWorkflowId, type ReviewFlow } from '../services/workflowApi';
import ChatLibrary from './ChatLibrary';
import ChatMemoryDialog from './ChatMemoryDialog';
import './ChatPage.css';

const suggestions = [
  [ChartCandlestick, '查看 600519 最近的成交 Tick', 'ticks'],
  [Star, '我的自选里有哪些标的？', 'watchlist'],
  [FlaskConical, '哪些因子已经通过验证？', 'factors'],
  [History, '列出最近的策略回测', 'backtests'],
  [BookOpen, '成交 Tick 和报价 Tick 有什么区别？', 'knowledge'],
  [ListChecks, '回测结果如何归因并改进因子？', 'knowledge'],
] as const;
const tools: [ChatTool, string][] = [
  ['auto', '自动选择'], ['memory', '运行复盘'], ['knowledge', '知识库'], ['market', '行情'], ['ticks', 'Tick'],
  ['watchlist', '自选'], ['factors', '因子'], ['backtests', '回测'],
];

type MemoryView = 'summary' | 'manage';
type OpenMemory = (view: MemoryView) => void;

function Source({ item, index, openMemory }: { item: Citation; index: number; openMemory?: OpenMemory }) {
  return <details className="chat-source">
    <summary><ListChecks size={15} /><strong>{item.label}</strong><span>{item.source}</span>
      {item.status === 'ok' ? <Check size={14} /> : <span>{item.status === 'empty' ? '暂无数据' : '未完成'}</span>}
      <ChevronDown size={13} /></summary>
    <div><p>{item.summary}</p>
      {item.tool === 'context' || item.tool === 'recall'
        ? <button className="chat-memory-source" aria-haspopup="dialog" disabled={!openMemory}
            onClick={() => openMemory?.(item.tool === 'context' ? 'summary' : 'manage')}>
            <Brain size={14} />{item.tool === 'context' ? '查看会话摘要' : '管理长期记忆'}
          </button>
        : <Link to={item.path}>[{index + 1}] {item.tool === 'knowledge' ? '查看关联页面' : '打开' + item.label} <ArrowUpRight size={12} /></Link>}
      {item.checked && <time>查询于 {new Date(item.checked).toLocaleString('zh-CN')}</time>}
    </div>
  </details>;
}

function Message({ turn, openMemory, recover }: { turn: Turn; openMemory?: OpenMemory; recover?: () => void }) {
  return <article className="chat-message" data-turn-id={turn.id}>
    <div className="chat-question">{turn.question}</div>
    <div className="chat-name">{turn.engine === 'openai'
      ? <><Sparkles size={17} />Agent</> : <><History size={17} />历史记录</>}
      {turn.state === 'stopped' && <small>已停止</small>}{turn.state === 'failed' && <small>未完成</small>}</div>
    {turn.sources.map((source, index) => <Source key={index} item={source} index={index} openMemory={openMemory} />)}
    {turn.pending && <div className="chat-progress"><LoaderCircle size={14} /> 正在读取{turn.pending}</div>}
    {turn.answer && <div className="chat-answer">{turn.answer}</div>}
    {turn.state === 'failed' && <button className="chat-recover" type="button" disabled={!recover}
      title="输入框为空时可填入这条问题，不会自动发送" onClick={recover}>
      <RefreshCw size={13} />重新填入问题
    </button>}
    {!turn.answer && !turn.pending && turn.state === 'running' && <div className="chat-progress">正在准备回答…</div>}
  </article>;
}

export default function ChatPage() {
  const [params, setParams] = useSearchParams();
  const [flow, setFlow] = useState<ReviewFlow>('A');
  const [runId, setRunId] = useState('');
  const [threads, setThreads] = useState<Thread[]>([]);
  const [model, setModel] = useState<string | null>(null);
  const [reading, setReading] = useState(true);
  const [readFailed, setReadFailed] = useState(false);
  const [active, setActive] = useState<string | null>(null);
  const [memoryView, setMemoryView] = useState<MemoryView | null>(null);
  const [messages, setMessages] = useState<Turn[]>([]);
  const [input, setInput] = useState('');
  const [folders, setFolders] = useState<Folder[]>([]);
  const latestRefresh = useRef(0);
  const [symbol, setSymbol] = useState('');
  const [tool, setTool] = useState<ChatTool>('auto');
  const [wide, setWide] = useState(() => matchMedia('(min-width: 850px)').matches);
  const [sidebar, setSidebar] = useState(true);
  const [drawer, setDrawer] = useState(false);
  const [editing, setEditing] = useState(false);
  const historyVisible = editing || (wide ? sidebar : drawer);
  const historyButton = useRef<HTMLButtonElement>(null);
  const closeButton = useRef<HTMLButtonElement>(null);
  const historyPane = useRef<HTMLElement>(null);
  const [busy, setBusy] = useState(false);
  const [loading, setLoading] = useState(false);
  const [historyFailed, setHistoryFailed] = useState(false);
  const [error, setError] = useState('');
  const abort = useRef<AbortController | null>(null);
  const log = useRef<HTMLDivElement>(null);
  const composer = useRef<HTMLTextAreaElement>(null);
  const follow = useRef(true);
  const welcome = !messages.length && !loading && !historyFailed;
  const canOpenMemory = !busy && !loading && !historyFailed;
  const reviewing = tool === 'memory';
  const validRun = validWorkflowId(runId.trim());
  const canSend = Boolean(model && input.trim() && !reading && !busy && !loading && !historyFailed && (!reviewing || validRun));

  // A deep link only selects the source. No question, lookup or model call
  // is initiated until the user explicitly sends a message.
  useEffect(() => {
    const requested = params.get('flow');
    if (requested !== 'A' && requested !== 'PA') return;
    setTool('memory');
    setSymbol('');
    setFlow(requested);
    setRunId(params.get('run_id') ?? '');
  }, [params]);

  function clearReviewLink() {
    if (!params.has('flow') && !params.has('run_id')) return;
    const next = new URLSearchParams(params);
    next.delete('flow');
    next.delete('run_id');
    setParams(next, { replace: true });
  }

  // The desktop preference and the temporary overlay have independent lifetimes.
  useEffect(() => {
    const desktop = matchMedia('(min-width: 850px)');
    function change() {
      const pane = historyPane.current;
      if (pane?.contains(document.activeElement) && !pane.querySelector('dialog[open]')) {
        historyButton.current?.focus({ preventScroll: true });
      }
      setDrawer(false);
      setWide(desktop.matches);
    }
    desktop.addEventListener('change', change);
    return () => desktop.removeEventListener('change', change);
  }, []);
  useLayoutEffect(() => {
    if (!wide && drawer) closeButton.current?.focus({ preventScroll: true });
  }, [wide, drawer]);
  function closeDrawer() {
    setDrawer(false);
    requestAnimationFrame(() => historyButton.current?.focus({ preventScroll: true }));
  }

  // Keep the same turn and relative position through wrapping, opening the
  // sidebar, or a virtual keyboard resize. Only follow when already at the end.
  useLayoutEffect(() => {
    const node = log.current;
    if (!node) return;
    let width = node.clientWidth, height = node.clientHeight;
    let anchor: { id?: string; index: number; fraction: number } | undefined;
    const turns = () => Array.from(node.querySelectorAll<HTMLElement>('[data-turn-id]'));
    function remember() {
      if (!node || width !== node.clientWidth || height !== node.clientHeight) return;
      follow.current = node.scrollHeight - node.scrollTop - height <= 3;
      if (follow.current) { anchor = undefined; return; }
      const top = node.getBoundingClientRect().top;
      const items = turns();
      const index = items.findIndex(item => item.getBoundingClientRect().bottom > top);
      if (index < 0) return;
      const rect = items[index].getBoundingClientRect();
      anchor = { id: items[index].dataset.turnId, index, fraction: (top - rect.top) / rect.height };
    }
    const observer = new ResizeObserver(() => {
      width = node.clientWidth;
      height = node.clientHeight;
      if (follow.current) node.scrollTop = node.scrollHeight;
      else if (anchor) {
        const items = turns();
        const item = items.find(turn => turn.dataset.turnId === anchor?.id) ?? items[Math.min(anchor.index, items.length - 1)];
        if (!item) return;
        const rect = item.getBoundingClientRect();
        node.scrollTop += rect.top - node.getBoundingClientRect().top + anchor.fraction * rect.height;
      }
    });
    node.addEventListener('scroll', remember);
    observer.observe(node);
    return () => { observer.disconnect(); node.removeEventListener('scroll', remember); };
  }, [welcome]);

  async function refresh() {
    const version = ++latestRefresh.current;
    setReading(true);
    try {
      const data = await listThreads();
      if (version !== latestRefresh.current) return;
      setThreads(data.items); setFolders(data.folders); setModel(data.model?.trim() || null);
      setReadFailed(false);
    } catch {
      if (version === latestRefresh.current) { setModel(null); setReadFailed(true); }
    } finally {
      if (version === latestRefresh.current) setReading(false);
    }
  }
  useEffect(() => { void refresh(); return () => abort.current?.abort(); }, []);
  useEffect(() => {
    if (log.current && follow.current) log.current.scrollTop = log.current.scrollHeight;
  }, [messages, loading]);
  useEffect(() => {
    const area = composer.current;
    if (area) { area.style.height = 'auto'; area.style.height = Math.min(area.scrollHeight, 154) + 'px'; }
  }, [input, welcome]);
  useEffect(() => {
    const viewport = window.visualViewport;
    if (!viewport) return;
    let frame = 0;
    const revealEditor = () => {
      cancelAnimationFrame(frame);
      frame = requestAnimationFrame(() => {
        if (viewport.scale !== 1 || viewport.height >= window.innerHeight - 60) return;
        const editor = composer.current?.closest('.chat-editor');
        if (editor?.contains(document.activeElement)) editor.scrollIntoView({ block: 'nearest' });
      });
    };
    viewport.addEventListener('resize', revealEditor);
    return () => { viewport.removeEventListener('resize', revealEditor); cancelAnimationFrame(frame); };
  }, []);

  async function select(id: string | null) {
    if (busy) return;
    abort.current?.abort();
    const current = new AbortController();
    abort.current = current;
    const keepDraft = id ? id === active : historyFailed || loading;
    setActive(id); setError(''); setMessages([]); setHistoryFailed(false);
    if (!keepDraft) {
      setInput(''); setSymbol(''); setTool('auto');
      setRunId(''); setFlow('A'); clearReviewLink();
    }
    setLoading(Boolean(id)); follow.current = true;
    if (!wide && drawer) closeDrawer();
    if (!id) { composer.current?.focus(); return; }
    try {
      const data = await history(id, current.signal);
      if (!current.signal.aborted) setMessages(data.items);
    } catch { if (!current.signal.aborted) setHistoryFailed(true); }
    finally { if (!current.signal.aborted) setLoading(false); }
  }

  async function send() {
    if (!canSend) return;
    const question = input.trim();
    const current = new AbortController();
    abort.current = current;
    follow.current = true;
    setBusy(true); setError(''); setInput('');
    const turn: Turn = { id: crypto.randomUUID(), question, answer: '', state: 'running', sources: [], engine: 'openai' };
    setMessages(prev => [...prev, turn]);
    function change(fn: (t: Turn) => Turn) {
      setMessages(prev => [...prev.slice(0, -1), fn(prev[prev.length - 1])]);
    }
    try {
      const context = tool === 'memory' ? { tool, flow, run_id: runId.trim() } as const : { tool, symbol } as const;
      await ask({ question, thread_id: active, engine: 'openai', ...context }, current.signal, event => {
        if (event.type === 'start') {
          setActive(event.thread);
          change(t => ({ ...t, id: event.id }));
          void refresh();
        } else if (event.type === 'tool') change(t => ({ ...t, pending: event.label }));
        else if (event.type === 'source') change(t => ({ ...t, sources: [...t.sources, event.source], pending: undefined }));
        else if (event.type === 'text') change(t => ({ ...t, answer: t.answer + event.text }));
        else change(t => ({ ...t, state: event.state, answer: event.answer, pending: undefined }));
      });
    } catch (e) {
      change(t => ({ ...t, state: current.signal.aborted ? 'stopped' : 'failed', pending: undefined }));
      if (!current.signal.aborted) {
        setError(e instanceof Error ? e.message : '本次问答未完成');
        // The editor remains writable while an answer streams.
        setInput(draft => draft || question);
      }
    } finally { setBusy(false); void refresh(); }
  }

  const editor = <div className="chat-editor">
    {reviewing && <div className="chat-review">
      <label>复盘流程<select aria-label="复盘流程" value={flow} disabled={busy} onChange={event => {
        setFlow(event.target.value as ReviewFlow); setRunId(''); clearReviewLink();
      }}>
        <option value="A">A · 量化研究</option>
        <option value="PA">PA · Agent 分析</option>
      </select></label>
      <label>运行 UUID<input aria-label="运行 UUID" aria-describedby="chat-review-hint" value={runId}
        disabled={busy} aria-invalid={Boolean(runId && !validRun)} spellCheck={false}
        autoComplete="off" placeholder="粘贴该流程的运行 UUID" onChange={event => {
          setRunId(event.target.value); clearReviewLink();
        }} /></label>
      <p id="chat-review-hint" role="status">
        {runId && !validRun && <strong>请输入有效的运行 UUID。</strong>}
        只读取所选运行的脱敏摘要。发送后才请求模型。
      </p>
    </div>}
    <textarea ref={composer} rows={2} aria-label="输入问题" aria-describedby="chat-notice"
      placeholder={reviewing ? '这次运行进展如何？下一步需要检查什么？' : '问行情、逐笔明细、因子、回测或知识库…'} maxLength={3000}
      value={input} onChange={e => setInput(e.target.value)} onKeyDown={e => {
        if (e.key === 'Enter' && !e.shiftKey && !e.nativeEvent.isComposing) { e.preventDefault(); void send(); }
      }} />
    <div className="chat-controls">
      <label><SlidersHorizontal size={14} /><select aria-label="选择工具" value={tool} disabled={busy} onChange={e => {
        setTool(e.target.value as ChatTool);
        if (e.target.value === 'memory') setSymbol('');
        if (reviewing) { clearReviewLink(); setRunId(''); }
      }}>
        {tools.map(([k, label]) => <option key={k} value={k}>{label}</option>)}</select></label>
      {!reviewing && <input aria-label="指定标的" placeholder="标的（可选）" value={symbol} maxLength={32} onChange={e => setSymbol(e.target.value)} />}
      <output className="chat-model" aria-label="问答模型" title={model ?? undefined}>
        {model ?? (reading ? '正在读取模型…' : readFailed ? '模型状态未知' : '未配置模型')}
      </output>
      {busy ? <button data-tone="stop" className="chat-send" aria-label="停止生成" onClick={() => abort.current?.abort()}><Square size={15} fill="currentColor" /></button>
        : <button data-tone="info" className="chat-send" aria-label="发送问题" disabled={!canSend} onClick={() => void send()}><ArrowUp size={20} /></button>}
    </div>
    {!model && !reading && <div className="chat-model-help" role="status">
      <span>{readFailed ? '无法读取模型配置和会话列表，请检查本机服务。'
        : <>请在本机 <code>backend/.env.chat</code> 填写 CHAT_BASE_URL、CHAT_MODEL 和 CHAT_API_KEY，保存后重新读取。</>}</span>
      <button type="button" onClick={() => void refresh()}><RefreshCw size={13} />重新读取</button>
    </div>}
  </div>;

  return <div className={'chat-page' + (historyVisible ? ' has-history' : '')}>
      {!wide && historyVisible && <button className="chat-scrim" tabIndex={-1} aria-label="关闭会话遮罩" onClick={closeDrawer} />}
      <aside id="chat-history" className="chat-history" ref={historyPane} hidden={!historyVisible}
        aria-label="历史会话" onKeyDown={event => {
          if (event.key === 'Escape' && !wide && !editing) closeDrawer();
        }}>
        {!wide && <button ref={closeButton} className="chat-history-close" aria-label="关闭历史会话"
          onClick={closeDrawer}><X size={17} /></button>}
        <button data-tone="info" className="chat-new" disabled={busy} onClick={() => void select(null)}><Plus size={16} />新建会话</button>
        <ChatLibrary threads={threads} folders={folders} active={active} busy={busy}
          onSelect={id => void select(id)} refresh={refresh} onEditingChange={setEditing} />
        <details className="chat-settings"><summary>模型设置</summary>
          <p>在本机 backend/.env.chat 填写 CHAT_BASE_URL、CHAT_MODEL 和 CHAT_API_KEY，保存后重新读取。请勿在对话中输入密钥。</p>
          <button disabled={reading} onClick={() => void refresh()}>{reading ? '读取中…' : '重新读取模型配置'}</button></details>
      </aside>
    <div className="chat-main" inert={!wide && historyVisible}>
      <header className="chat-header">
        <button ref={historyButton} aria-expanded={historyVisible} aria-controls="chat-history"
          onClick={() => wide ? setSidebar(v => !v) : setDrawer(true)} title="历史会话" aria-label="历史会话"><PanelLeft size={17} /></button>
        <strong>Agent 问答</strong>
        <span>{threads.find(t => t.id === active)?.title}</span>
        <small>只读</small>
        <button type="button" className="chat-memory-trigger" aria-label="管理记忆" aria-haspopup="dialog"
          title="管理记忆" disabled={!canOpenMemory} onClick={() => setMemoryView('manage')}><Brain size={16} />记忆</button>
        <button onClick={() => void select(null)} disabled={busy} title="新建会话" aria-label="新建会话"><Plus size={18} /></button>
      </header>
      {historyFailed && <div className="chat-error chat-history-error" role="alert">
        <span>会话暂时无法读取，已暂停发送。重试或新建会话会保留草稿。</span>
        <button type="button" onClick={() => void select(active)}><RefreshCw size={13} />重试读取</button>
        <button type="button" onClick={() => void select(null)}><Plus size={14} />带草稿新建会话</button>
      </div>}
      {error && <div className="chat-error" role="alert">{error}<button aria-label="关闭提示" onClick={() => setError('')}><X size={14} /></button></div>}
      {welcome ? <div className="chat-welcome"><div>
        <div className="chat-title"><Sparkles size={30} strokeWidth={1.65} /><h1>今天想研究什么？</h1></div>
        {editor}
        {reviewing ? <div className="chat-ideas"><button title="填入复盘问题" onClick={() => {
          setInput('请根据本次运行的证据，说明当前阶段、阻断原因和下一步检查项。'); composer.current?.focus();
        }}><History size={16} /><span>复盘当前阶段与阻断原因</span><ArrowUpRight size={14} /></button></div>
        : <div className="chat-ideas">{suggestions.map(([Icon, text, kind]) =>
          <button key={text} title="填入示例问题" onClick={() => {
            setTool(kind); setInput(text); composer.current?.focus();
          }}><Icon size={16} /><span>{text}</span><ArrowUpRight size={14} /></button>)}</div>}
      </div></div> : <>
        <div className="chat-log" ref={log} role="region" tabIndex={0} aria-label="会话消息">
          <div>{loading && <p>正在读取会话…</p>}{messages.map(turn => <Message key={turn.id} turn={turn}
            openMemory={canOpenMemory ? setMemoryView : undefined}
            recover={busy || input ? undefined : () => {
              setInput(turn.question); composer.current?.focus();
            }} />)}</div>
        </div>
        <div className="chat-dock">{editor}</div>
      </>}
      <footer id="chat-notice"><strong>每次发送都可能产生模型费用。</strong>模型会收到问题、必要上下文和查询摘要，请勿输入凭据。　Shift + Enter 换行</footer>
    </div>
    {memoryView && <ChatMemoryDialog threadId={active} showSummary={memoryView === 'summary'} close={() => setMemoryView(null)} />}
  </div>;
}
