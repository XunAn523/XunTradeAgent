import { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react';
import { Brain, Pencil, Plus, Trash2, X } from 'lucide-react';
import {
  addMemory, clearMemories, deleteMemory, editMemory, getChatMemories, setMemoryEnabled,
  type ChatMemories, type SavedMemory,
} from '../services/chat';
import { ApiError } from '../services/http';
import './ChatMemoryDialog.css';

type Action = { name: 'edit'; item?: SavedMemory } | { name: 'delete'; item: SavedMemory } | { name: 'clear' };
const kinds = { preference: '回答偏好', research: '研究笔记' };

export default function ChatMemoryDialog({ threadId, showSummary, close }: {
  threadId: string | null; showSummary: boolean; close: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const read = useRef<AbortController | null>(null);
  const trigger = useRef<HTMLElement | null>(null);
  const [data, setData] = useState<ChatMemories | null>(null);
  const [action, setAction] = useState<Action | null>(null);
  const [kind, setKind] = useState<SavedMemory['kind']>('preference');
  const [text, setText] = useState('');
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');
  const [status, setStatus] = useState('');
  const [conflict, setConflict] = useState<{ draft?: string } | null>(null);
  const trimmed = text.trim();
  const length = Array.from(trimmed).length;
  const editing = action?.name === 'edit';
  const title = !action ? '记忆管理' : action.name === 'clear' ? '清空长期记忆'
    : action.name === 'delete' ? '删除记忆' : action.item ? '编辑记忆' : '添加记忆';

  const refresh = useCallback(async (afterWrite = false) => {
    read.current?.abort();
    const request = new AbortController();
    read.current = request;
    setError('');
    try {
      const result = await getChatMemories(threadId, request.signal);
      if (!request.signal.aborted) setData(result);
    } catch (reason) {
      if (request.signal.aborted) return;
      setData(null);
      setError(afterWrite ? '更改已提交，暂时无法读取最新记忆。请重新读取。'
        : reason instanceof ApiError && reason.status === 428 ? reason.message : '无法读取记忆，请稍后重试。');
    }
  }, [threadId]);

  useLayoutEffect(() => {
    const node = dialog.current!;
    node.showModal();
    return () => node.close();
  }, []);
  useEffect(() => {
    void refresh();
    return () => read.current?.abort();
  }, [refresh]);
  useLayoutEffect(() => {
    if (action) {
      dialog.current?.querySelector<HTMLElement>(editing ? 'textarea' : '.memory-cancel')?.focus();
    } else if (!saving && conflict) {
      dialog.current?.querySelector<HTMLElement>('.memory-conflict')?.focus();
    } else if (!saving && trigger.current) {
      const previous = trigger.current;
      trigger.current = null;
      const fallback = dialog.current?.querySelector<HTMLButtonElement>('.memory-add, .memory-retry');
      (previous.isConnected && !previous.matches(':disabled') ? previous : fallback)?.focus();
    }
  }, [action, editing, saving, conflict]);

  function open(next: Action, button: HTMLButtonElement) {
    trigger.current = button;
    setError(''); setStatus(''); setConflict(null);
    if (next.name === 'edit') {
      setKind(next.item?.kind ?? 'preference');
      setText(next.item?.text ?? '');
    }
    setAction(next);
  }
  function back() {
    if (saving) return;
    if (!action) { close(); return; }
    setError('');
    setAction(null);
  }
  async function commit(write: (revision: string) => Promise<Response>, message: string) {
    if (saving || !data) return;
    setSaving(true); setError(''); setStatus(''); setConflict(null);
    try {
      await write(data.revision);
      if (!dialog.current) return;
      await refresh(true);
      setAction(null);
      setStatus(message);
    } catch (reason) {
      if (reason instanceof ApiError && (reason.status === 412 || reason.status === 428)) {
        // Never attach a newer revision to an old form or destructive confirmation.
        if (!dialog.current) return;
        trigger.current = null;
        setConflict({ draft: editing ? text : undefined });
        setAction(null);
        setData(null);
        await refresh();
        return;
      }
      setError(reason instanceof Error ? reason.message : '操作未完成，请稍后重试。');
    } finally { setSaving(false); }
  }

  return <dialog ref={dialog} className="chat-memory" aria-labelledby="memory-title"
    onCancel={event => { event.preventDefault(); back(); }}>
    <header>
      <Brain size={19} /><h2 id="memory-title">{title}</h2>
      <button type="button" aria-label={action ? '返回记忆管理' : '关闭记忆管理'} disabled={saving} onClick={back}>
        <X size={18} />
      </button>
    </header>
    {conflict && <section className="memory-conflict" tabIndex={-1}>
      <div className="memory-error" role="alert">记忆版本不匹配，本次操作未生效。请核对最新内容后重新操作。</div>
      {conflict.draft && <label>未保存的草稿（仅供复制）
        <textarea rows={2} readOnly value={conflict.draft} onFocus={event => event.currentTarget.select()} />
      </label>}
    </section>}
    {error && <div className="memory-error" role="alert">{error}</div>}
    {!data && (error
      ? <button type="button" className="memory-retry" onClick={() => void refresh()}>重新读取</button>
      : <p className="memory-loading" role="status">正在读取记忆…</p>)}
    {data && <div className="memory-body" hidden={!!action} tabIndex={0} role="region" aria-label="会话与长期记忆设置">
      <section>
        <h3>当前会话</h3>
        <p>保留最近 {data.recent_limit} 轮上下文。更早的对话摘要仅用于本会话。</p>
        {data.summary ? <details className="memory-summary" open={showSummary}>
          <summary>会话摘要</summary><p>{data.summary}</p>
        </details> : <p>当前会话暂无摘要。</p>}
      </section>
      <section>
        <div className="memory-row">
          <h3>跨会话记忆</h3>
          <button type="button" role="switch" aria-label="跨会话记忆" aria-checked={data.enabled}
            aria-describedby="memory-scope" disabled={saving} onClick={event => {
              trigger.current = event.currentTarget;
              void commit(revision => setMemoryEnabled(!data.enabled, revision), '记忆设置已更新。');
            }}>
            {data.enabled ? '已开启' : '已关闭'}<span aria-hidden="true" />
          </button>
        </div>
        <p id="memory-scope">默认关闭。手动保存并开启后，普通问答会将偏好和相关笔记发送给配置的模型。删除记忆不会改写历史回答。运行复盘不使用这些记忆。</p>
      </section>
      <section>
        <div className="memory-row">
          <h3>长期记忆 · {data.items.length}</h3>
          <button className="memory-add" disabled={saving} onClick={event => open({ name: 'edit' }, event.currentTarget)}>
            <Plus size={14} />添加记忆
          </button>
        </div>
        <div role="status" className="memory-status">{saving ? '正在保存…' : status}</div>
        {!data.items.length ? <p>尚未保存记忆。可以添加回答偏好或研究笔记。</p> :
          <ul>{data.items.map((item, index) => <li key={item.id}>
            <div className="memory-row">
              <strong>{kinds[item.kind]}</strong>
              <time dateTime={item.updated_at}>{new Date(item.updated_at).toLocaleDateString('zh-CN')}</time>
              <button title="编辑记忆" aria-label={`编辑记忆 ${index + 1}`} disabled={saving}
                onClick={event => open({ name: 'edit', item }, event.currentTarget)}><Pencil size={15} /></button>
              <button title="删除记忆" aria-label={`删除记忆 ${index + 1}`} disabled={saving}
                onClick={event => open({ name: 'delete', item }, event.currentTarget)}><Trash2 size={15} /></button>
            </div>
            <p>{item.text}</p>
          </li>)}</ul>}
        {!!data.items.length && <button className="memory-clear" disabled={saving}
          onClick={event => open({ name: 'clear' }, event.currentTarget)}>清空长期记忆</button>}
      </section>
    </div>}
    {action && data && <form onSubmit={event => {
      event.preventDefault();
      if (action.name === 'clear') void commit(clearMemories, '长期记忆已清空。');
      else if (action.name === 'delete') void commit(revision => deleteMemory(action.item.id, revision), '记忆已删除。');
      else if (length && length <= 400 && trimmed !== action.item?.text) {
        const item = action.item;
        void commit(revision => item ? editMemory(item.id, trimmed, revision) : addMemory(kind, trimmed, revision), '记忆已保存。');
      }
    }}>
      {action.name === 'edit' ? <>
        <label>记忆类型<select disabled={saving || !!action.item} value={kind}
          onChange={event => setKind(event.target.value as SavedMemory['kind'])}>
          <option value="preference">回答偏好</option><option value="research">研究笔记</option>
        </select></label>
        <label>记忆内容<textarea value={text} disabled={saving} required rows={4}
          onChange={event => setText(event.target.value)} aria-invalid={length > 400}
          aria-describedby="memory-help" placeholder={kind === 'preference' ? '例如，先给结论，再列出数据来源。' : '例如，重点比较成交量因子与波动率因子。'} />
        </label>
        <p id="memory-help">请勿保存凭据、账户或订单信息。<span className={length > 400 ? 'memory-error' : ''}>
          {length > 400 && '已超出字数限制　'}{length} / 400 字
        </span></p>
        <p>{data.enabled ? '当前已开启跨会话记忆，相关摘要可随普通问答发送给模型。' : '当前跨会话记忆已关闭，保存不会自动开启。'}</p>
      </> : action.name === 'delete'
        ? <><p>确认删除这条记忆？此操作无法撤销。</p><blockquote>{action.item.text}</blockquote></>
        : <p>确认清空全部 {data.items.length} 条长期记忆？此操作无法撤销。会话记录与会话摘要会保留。</p>}
      <footer>
        <button className="memory-cancel" type="button" disabled={saving} onClick={back}>取消</button>
        <button type="submit" data-tone={editing ? 'info' : 'stop'}
          disabled={saving || (action.name === 'edit' && (!length || length > 400 || trimmed === action.item?.text))}>
          {saving ? '处理中…' : editing ? '保存记忆' : action.name === 'delete' ? '确认删除' : '确认清空'}
        </button>
      </footer>
    </form>}
  </dialog>;
}
