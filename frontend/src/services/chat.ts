import { fetchResponse, requestJson } from './http';
import type { ReviewFlow } from './workflowApi';

export type Folder = { id: string; name: string };
export type Thread = { id: string; title: string; folder_id: string | null; updated_at: string };
export type ChatTool = 'auto' | 'market' | 'ticks' | 'watchlist' | 'factors' | 'backtests' | 'knowledge' | 'memory';
type Question = { thread_id: string | null; question: string; engine: 'openai' } & (
  | { tool: 'memory'; flow: ReviewFlow; run_id: string; symbol?: never }
  | { tool: Exclude<ChatTool, 'memory'>; symbol: string; flow?: never; run_id?: never }
);
export type Citation = { tool: string; label: string; source: string; path: string; summary: string;
  status: 'ok' | 'empty' | 'failed'; checked?: string };
export type Turn = { id: string; question: string; answer: string; sources: Citation[]; engine: 'openai' | 'local';
  state: 'running' | 'completed' | 'stopped' | 'failed'; pending?: string };
export type ChatEvent = { type: 'start'; thread: string; id: string } | { type: 'text'; text: string }
  | { type: 'tool'; label: string } | { type: 'source'; source: Citation }
  | { type: 'done'; answer: string; state: Turn['state'] };

function browserId() {
  const key = 'xuntrade.chat.browser';
  try {
    const id = localStorage.getItem(key);
    if (id) return id;
    const created = crypto.randomUUID();
    localStorage.setItem(key, created);
    return created;
  } catch { return crypto.randomUUID(); }
}
const headers = { 'X-Chat-Browser': browserId() };
export const listThreads = () => requestJson<{ items: Thread[]; folders: Folder[]; model: string | null }>('/v1/chat/threads', { headers });
const jsonHeaders = { ...headers, 'Content-Type': 'application/json' };
export const editThread = (id: string, fields: Partial<Pick<Thread, 'title' | 'folder_id'>>) =>
  requestJson<Thread>('/v1/chat/threads/' + id, { method: 'PATCH', headers: jsonHeaders, body: JSON.stringify(fields) });
export const saveFolder = (name: string, id?: string) =>
  requestJson<Folder>('/v1/chat/folders' + (id ? '/' + id : ''),
    { method: id ? 'PATCH' : 'POST', headers: jsonHeaders, body: JSON.stringify({ name }) });
export const deleteFolder = (id: string) =>
  requestJson<{ id: string }>('/v1/chat/folders/' + id, { method: 'DELETE', headers });
export const history = (id: string, signal: AbortSignal) =>
  requestJson<{ items: Turn[] }>('/v1/chat/threads/' + id, { headers, signal });

export type SavedMemory = {
  id: string; kind: 'preference' | 'research'; text: string; updated_at: string;
};
export type ChatMemories = {
  enabled: boolean; items: SavedMemory[]; summary: string | null; recent_limit: number;
};

const memoriesPath = '/v1/chat/memories';
export const getChatMemories = (threadId: string | null, signal: AbortSignal) =>
  requestJson<ChatMemories>(memoriesPath + (threadId ? '?' + new URLSearchParams({ thread_id: threadId }) : ''),
    { headers, signal });

// A write may return 204. Always use the subsequent GET as the displayed state.
export const setMemoryEnabled = (enabled: boolean) =>
  fetchResponse(memoriesPath + '/settings', { method: 'PUT', headers: jsonHeaders, body: JSON.stringify({ enabled }) });
export const addMemory = (kind: SavedMemory['kind'], text: string) =>
  fetchResponse(memoriesPath, { method: 'POST', headers: jsonHeaders, body: JSON.stringify({ kind, text }) });
export const editMemory = (id: string, text: string) =>
  fetchResponse(memoriesPath + '/' + encodeURIComponent(id), { method: 'PATCH', headers: jsonHeaders, body: JSON.stringify({ text }) });
export const deleteMemory = (id: string) =>
  fetchResponse(memoriesPath + '/' + encodeURIComponent(id), { method: 'DELETE', headers });
export const clearMemories = () => fetchResponse(memoriesPath, { method: 'DELETE', headers });

export async function ask(payload: Question,
  signal: AbortSignal, receive: (event: ChatEvent) => void) {
  const response = await fetchResponse('/v1/chat/ask', {
    signal, method: 'POST', headers: { ...headers, 'Content-Type': 'application/json', Accept: 'application/x-ndjson' },
    body: JSON.stringify(payload),
  }, 120000);
  if (!response.body) throw Error('未收到回答流');
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let buffer = '';
  let complete = false;
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += value;
      const lines = buffer.split('\n');
      buffer = lines.pop() ?? '';
      for (const line of lines) {
        if (!line.trim()) continue;
        const event = JSON.parse(line) as ChatEvent;
        receive(event);
        if (event.type === 'done') complete = true;
      }
    }
    if (!complete) throw Error('连接中断，请查看会话记录。');
  } finally { reader.releaseLock(); }
}
