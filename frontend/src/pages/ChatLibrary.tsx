import { useLayoutEffect, useMemo, useRef, useState } from 'react';
import type { DragEvent, FormEvent } from 'react';
import { ChevronRight, Ellipsis, FolderClosed, FolderOpen, FolderPlus, MessageSquare, Pencil, Search, Trash2, X } from 'lucide-react';
import { deleteFolder, editThread, saveFolder, type Folder, type Thread } from '../services/chat';

type Props = {
  threads: Thread[];
  folders: Folder[];
  active: string | null;
  busy: boolean;
  onSelect: (id: string) => void;
  onEditingChange: (open: boolean) => void;
  refresh: () => Promise<void>;
};
type Edit = { kind: 'thread'; thread: Thread } | { kind: 'folder'; folder?: Folder };
const transferType = 'application/x-xuntrade-chat-thread';

function LibraryDialog({ edit, folders, close, saved }: {
  edit: Edit; folders: Folder[]; close: () => void; saved: (destination: string | null) => Promise<void>;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const thread = edit.kind === 'thread' ? edit.thread : undefined;
  const folder = edit.kind === 'folder' ? edit.folder : undefined;
  const original = thread?.title ?? folder?.name ?? '';
  const [name, setName] = useState(original);
  const [destination, setDestination] = useState(thread?.folder_id ?? '');
  const [removing, setRemoving] = useState(false);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');
  const title = thread ? '编辑会话' : removing ? '删除文件夹' : folder ? '编辑文件夹' : '新建文件夹';
  const moved = Boolean(thread && (thread.folder_id ?? '') !== destination);
  const changed = name.trim() !== original || moved;

  useLayoutEffect(() => {
    const node = dialog.current!;
    node.showModal();
    node.querySelector('input')?.select();
    return () => node.close();
  }, []);

  async function submit(event: FormEvent) {
    event.preventDefault();
    if (saving || (!removing && (!changed || !name.trim()))) return;
    setSaving(true); setError('');
    try {
      if (thread) {
        const updated = await editThread(thread.id, {
          ...(name.trim() !== original && { title: name.trim() }),
          ...(moved && { folder_id: destination || null }),
        });
        await saved(updated.folder_id);
      } else if (removing && folder) {
        await deleteFolder(folder.id);
        await saved(null);
      } else {
        const updated = await saveFolder(name.trim(), folder?.id);
        await saved(updated.id);
      }
      close();
    } catch (e) {
      setError(e instanceof Error ? e.message : '保存失败，请重试。');
      setSaving(false);
    }
  }

  return <dialog className="chat-library-dialog" ref={dialog} aria-labelledby="chat-library-title"
    onCancel={event => { event.preventDefault(); if (!saving) close(); }}>
    <form onSubmit={submit}>
      <header><h2 id="chat-library-title">{title}</h2>
        <button type="button" disabled={saving} aria-label="关闭" onClick={close}><X size={17} /></button></header>
      {removing ? <p>删除“{folder?.name}”后，里面的会话将移回“未分类”。所有消息都会保留。</p> : <>
        <label>{thread ? '会话标题' : '文件夹名称'}
          <input value={name} maxLength={thread ? 120 : 48} required disabled={saving}
            placeholder={thread ? '输入会话标题' : '例如，A 股研究'} onChange={event => setName(event.target.value)} /></label>
        {thread && <label>所属文件夹
          <select value={destination} disabled={saving} onChange={event => setDestination(event.target.value)}>
            <option value="">未分类</option>
            {folders.map(item => <option key={item.id} value={item.id}>{item.name}</option>)}
          </select></label>}
      </>}
      {error && <div role="alert">{error}</div>}
      <footer>
        {folder && !removing && <button type="button" className="chat-library-remove" disabled={saving}
          onClick={() => { setError(''); setRemoving(true); }}><Trash2 size={14} />删除文件夹</button>}
        <button type="button" onClick={close} disabled={saving}>取消</button>
        <button type="submit" data-tone={removing ? 'stop' : 'info'}
          disabled={saving || (!removing && (!name.trim() || !changed))}>
          {saving ? '处理中…' : removing ? '确认删除' : !folder && !thread ? '创建' : '保存'}
        </button>
      </footer>
    </form>
  </dialog>;
}

export default function ChatLibrary({ threads, folders, active, busy, onSelect, refresh, onEditingChange }: Props) {
  const [search, setSearch] = useState('');
  const [edit, setEdit] = useState<Edit | null>(null);
  const [collapsed, setCollapsed] = useState<Set<string>>(new Set());
  const [dropTarget, setDropTarget] = useState<string | null>(null);
  const [moving, setMoving] = useState(false);
  const [error, setError] = useState('');
  const query = search.trim().toLowerCase();
  const disabled = busy || moving;
  useLayoutEffect(() => { onEditingChange(edit !== null); }, [edit, onEditingChange]);
  const groups = useMemo(() => {
    const byId = new Map<string, Thread[]>();
    for (const thread of threads) {
      const key = thread.folder_id ?? '';
      if (!byId.has(key)) byId.set(key, []);
      byId.get(key)!.push(thread);
    }
    return [...folders, { id: '', name: folders.length ? '未分类' : '最近会话' }].flatMap(folder => {
      const matches = folder.name.toLowerCase().includes(query);
      const items = (byId.get(folder.id) ?? []).filter(t => matches || t.title.toLowerCase().includes(query));
      return matches || items.length ? [{ ...folder, items }] : [];
    });
  }, [threads, folders, query]);

  function toggle(id: string, expand = false) {
    setCollapsed(previous => {
      const next = new Set(previous);
      if (expand || next.has(id)) next.delete(id); else next.add(id);
      return next;
    });
  }

  async function saved(id: string | null) {
    setSearch(''); setError(''); toggle(id ?? '', true);
    await refresh();
  }

  async function drop(event: DragEvent, id: string) {
    event.preventDefault(); setDropTarget(null);
    const threadId = event.dataTransfer.getData(transferType);
    const thread = threads.find(item => item.id === threadId);
    if (!thread || disabled || (thread.folder_id ?? '') === id) return;
    setMoving(true);
    try {
      await editThread(thread.id, { folder_id: id || null });
      await saved(id);
    } catch (e) { setError(e instanceof Error ? e.message : '移动失败，请重试。'); }
    finally { setMoving(false); }
  }

  return <>
    <label className="chat-search"><Search size={14} />
      <input type="search" aria-label="搜索会话" placeholder="搜索会话或文件夹" value={search}
        onChange={event => setSearch(event.target.value)} /></label>
    <div className="chat-library-heading"><span>会话</span>
      <button disabled={disabled} onClick={() => setEdit({ kind: 'folder' })}><FolderPlus size={15} />新建文件夹</button>
    </div>
    {error && <p className="chat-library-error" role="alert">{error}</p>}
    <nav className="chat-library" aria-label="会话列表" tabIndex={0}>
      {!groups.length && <p>没有匹配的会话或文件夹</p>}
      {groups.map(({ id, name, items }) => {
        const expanded = Boolean(query) || !collapsed.has(id);
        const Icon = id ? expanded ? FolderOpen : FolderClosed : MessageSquare;
        return <section key={id} className={dropTarget === id ? 'is-target' : ''} aria-label={name}
          onDragOver={event => {
            if (!disabled && event.dataTransfer.types.includes(transferType)) {
              event.preventDefault(); event.dataTransfer.dropEffect = 'move'; setDropTarget(id);
            }
          }}
          onDragLeave={event => { if (!event.currentTarget.contains(event.relatedTarget as Node | null)) setDropTarget(null); }}
          onDrop={event => void drop(event, id)}>
          <div className="chat-library-row">
            <button className="chat-folder" aria-expanded={expanded} disabled={Boolean(query)} title={name}
              onClick={() => toggle(id)}>
              <ChevronRight size={13} /><Icon size={15} /><span>{name}</span><small>{items.length}</small>
            </button>
            {id && <button className="chat-library-edit" title="编辑文件夹" aria-label={'编辑文件夹 ' + name}
              disabled={disabled} onClick={() => setEdit({ kind: 'folder', folder: { id, name } })}><Ellipsis size={16} /></button>}
          </div>
          {expanded && items.map(thread => <div key={thread.id} className="chat-library-row chat-thread"
            draggable={!disabled} onDragStart={event => {
              event.dataTransfer.effectAllowed = 'move'; event.dataTransfer.setData(transferType, thread.id);
            }} onDragEnd={() => setDropTarget(null)}>
            <button disabled={disabled} aria-current={active === thread.id} onClick={() => onSelect(thread.id)}
              title={thread.title}><span>{thread.title}</span></button>
            <button className="chat-library-edit" title="修改标题或移动会话" aria-label={'编辑会话 ' + thread.title}
              disabled={disabled} onClick={() => setEdit({ kind: 'thread', thread })}><Pencil size={14} /></button>
          </div>)}
          {expanded && !items.length && !query && <p>{id ? '拖入会话，或点击会话旁的铅笔归类' : threads.length ? '暂无未分类会话' : '发送问题后，会话会保存在这里。'}</p>}
        </section>;
      })}
    </nav>
    {edit && <LibraryDialog edit={edit} folders={folders} close={() => setEdit(null)} saved={saved} />}
  </>;
}
