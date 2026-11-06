import { ApiError } from './http';
import type { AgentRunEvent } from './agentApi';

const MAX_FRAME_BYTES = 256 * 1024;
const encoder = new TextEncoder();
const invalid = () => new ApiError('Agent 事件流不符合协议。', 0, 'AGENT_EVENT_STREAM_INVALID');

function checkedEvent(value: unknown, runId: string): AgentRunEvent {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw invalid();
  const event = value as Record<string, unknown>;
  if (typeof event.run_id !== 'string' || event.run_id !== runId || !Number.isSafeInteger(event.sequence) || Number(event.sequence) < 1
      || typeof event.timestamp !== 'string' || !Number.isFinite(Date.parse(event.timestamp))
      || !event.payload || typeof event.payload !== 'object' || Array.isArray(event.payload)) throw invalid();
  for (const field of ['event_id', 'type', 'correlation_id']) {
    if (typeof event[field] !== 'string' || !event[field] || event[field].length > 160 || event[field].includes('\0')) throw invalid();
  }
  const stack: Array<[unknown, number]> = [[event, 0]];
  let nodes = 0;
  while (stack.length) {
    const [item, depth] = stack.pop()!;
    if (++nodes > 10000 || depth > 32 || (typeof item === 'number' && !Number.isFinite(item))) throw invalid();
    if (item && typeof item === 'object') for (const child of Object.values(item)) stack.push([child, depth + 1]);
  }
  return event as AgentRunEvent;
}

/** Incremental SSE lines, including CRLF and UTF-8 split across network chunks. */
export class AgentEventParser {
  private decoder = new TextDecoder('utf-8', { fatal: true });
  private buffer = '';
  private data: string[] = [];
  private id: string | null = null;
  private type: string | null = null;
  private bytes = 0;

  constructor(private runId: string, private emit: (event: AgentRunEvent) => void) {}

  push(chunk?: Uint8Array, final = false) {
    try { this.buffer += final ? this.decoder.decode() : this.decoder.decode(chunk, { stream: true }); }
    catch { throw invalid(); }
    while (true) {
      const boundary = this.buffer.search(/[\r\n]/);
      if (boundary < 0) break;
      if (!final && this.buffer[boundary] === '\r' && boundary === this.buffer.length - 1) break;
      const length = this.buffer.slice(boundary, boundary + 2) === '\r\n' ? 2 : 1;
      this.line(this.buffer.slice(0, boundary), length);
      this.buffer = this.buffer.slice(boundary + length);
    }
    if (this.bytes + encoder.encode(this.buffer).byteLength > MAX_FRAME_BYTES) throw invalid();
    if (final) {
      if (this.buffer) this.line(this.buffer, 0);
      this.buffer = '';
      if (this.data.length) throw new ApiError('Agent 事件流在完整事件之前中断。', 0, 'AGENT_EVENT_STREAM_INTERRUPTED');
    }
  }

  private line(line: string, ending: number) {
    this.bytes += encoder.encode(line).byteLength + ending;
    if (this.bytes > MAX_FRAME_BYTES) throw invalid();
    if (!line) {
      if (this.data.length) {
        let decoded: unknown;
        try { decoded = JSON.parse(this.data.join('\n')); } catch { throw invalid(); }
        const event = checkedEvent(decoded, this.runId);
        if ((this.id !== null && this.id !== event.event_id) || (this.type && this.type !== event.type)) throw invalid();
        this.emit(event);
      }
      this.data = []; this.bytes = 0; this.id = null; this.type = null;
      return;
    }
    if (line.startsWith(':')) return;
    const colon = line.indexOf(':');
    const field = colon < 0 ? line : line.slice(0, colon);
    let value = colon < 0 ? '' : line.slice(colon + 1);
    if (value.startsWith(' ')) value = value.slice(1);
    if (field === 'data') this.data.push(value);
    else if (field === 'id') { if (value.includes('\0')) throw invalid(); this.id = value; }
    else if (field === 'event') this.type = value;
  }
}
