import { fetchResponse, requestJson } from './http';

export type Thread = { id: string; title: string; updated_at: string };
export type Citation = { tool: string; label: string; source: string; path: string; summary: string;
  status: 'ok' | 'empty' | 'failed'; checked?: string };
export type Turn = { id: string; question: string; answer: string; sources: Citation[]; engine: string;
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
export const listThreads = () => requestJson<{ items: Thread[]; model: string | null }>('/v1/chat/threads', { headers });
export const history = (id: string, signal: AbortSignal) =>
  requestJson<{ items: Turn[] }>('/v1/chat/threads/' + id, { headers, signal });

export async function ask(payload: { thread_id: string | null; question: string; tool: string; engine: string; symbol: string },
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
