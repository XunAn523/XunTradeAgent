/** Shared JSON transport: cancellation, bounded IO and durable command retries. */
const baseUrl = (import.meta.env.VITE_API_BASE_URL ?? 'http://127.0.0.1:8000').replace(/\/+$/, '');

export class ApiError extends Error {
  constructor(message: string, readonly status: number, readonly code?: string) { super(message); this.name = 'ApiError'; }
}

export async function fetchResponse(path: string, init: RequestInit = {}, timeout = 15000): Promise<Response> {
  const headers = new Headers(init.headers);
  if (!headers.has('Accept')) headers.set('Accept', 'application/json');
  headers.set('X-Request-ID', crypto.randomUUID());
  const signal = init.signal ? AbortSignal.any([init.signal, AbortSignal.timeout(timeout)]) : AbortSignal.timeout(timeout);
  let response: Response;
  try { response = await fetch(`${baseUrl}${path}`, { ...init, signal, headers }); }
  catch {
    if (init.signal?.aborted) throw new DOMException('请求已取消', 'AbortError');
    throw new ApiError(signal.aborted ? '请求超时，可重试同一操作。' : '无法连接 API，请确认服务状态。', 0);
  }
  if (!response.ok) {
    const body = await response.json().catch(() => null) as { detail?: unknown; error?: { message?: string; code?: string } } | null;
    const detail = typeof body?.detail === 'string' ? body.detail : Array.isArray(body?.detail)
      ? body.detail.map((item: { msg?: string }) => item.msg ?? '字段无效').join('；') : body?.error?.message;
    throw new ApiError(detail ?? `请求失败（HTTP ${response.status}）`, response.status, body?.error?.code);
  }
  return response;
}

export async function requestJson<T>(path: string, init: RequestInit = {}): Promise<T> {
  const response = await fetchResponse(path, init);
  try { return await response.json() as T; }
  catch (error) {
    if (init.signal?.aborted) throw new DOMException('请求已取消', 'AbortError');
    if (error instanceof DOMException && ['AbortError', 'TimeoutError'].includes(error.name)) throw new ApiError('请求超时，可重试同一操作。', 0);
    throw new ApiError('API 返回了无效的 JSON 响应。', 0);
  }
}

export async function requestBlob(path: string, init: RequestInit = {}): Promise<Blob> {
  return (await fetchResponse(path, init)).blob();
}

type PendingCommand = { body: string; key: string };
const memoryKeys = new Map<string, PendingCommand[]>();

function canonicalBody(payload: unknown): string {
  return JSON.stringify(payload, (_key, value) => value && typeof value === 'object' && !Array.isArray(value)
    ? Object.fromEntries(Object.keys(value).sort().map((key) => [key, value[key]])) : value);
}

function pendingCommands(name: string): PendingCommand[] {
  if (memoryKeys.has(name)) return memoryKeys.get(name)!;
  try {
    const stored = JSON.parse(sessionStorage.getItem(name) ?? 'null');
    const entries: unknown[] = Array.isArray(stored) ? stored : stored ? [stored] : [];
    const valid = entries.filter((value): value is PendingCommand => Boolean(value && typeof value === 'object'
      && typeof (value as PendingCommand).body === 'string' && typeof (value as PendingCommand).key === 'string'));
    memoryKeys.set(name, valid);return valid;
  } catch { memoryKeys.set(name, []);return []; }
}

function storePending(name: string, values: PendingCommand[]) {
  // An empty in-memory entry also prevents a failed storage removal reviving an old command.
  memoryKeys.set(name, values);
  try {
    if (values.length) sessionStorage.setItem(name, JSON.stringify(values)); else sessionStorage.removeItem(name);
  } catch { /* In-memory retry remains available. */ }
}

function commandKey(path: string, body: string) {
  const name = `xuntradeagent.pending:${path}`;
  const pending = pendingCommands(name);
  let value = pending.find((item) => {
    try { return canonicalBody(JSON.parse(item.body)) === body; } catch { return false; }
  });
  if (!value) {
    if (pending.length >= 100) throw new ApiError('有过多结果未确认的操作，请先核对并重试原操作。', 0);
    value = { body, key: crypto.randomUUID() };pending.push(value);
  }
  storePending(name, pending);
  return { name, value };
}

async function sendCommand<T>(path: string, payload: unknown, signal: AbortSignal | undefined, bodyKey: boolean,
  validate?: (value: unknown) => boolean): Promise<T> {
  const body = canonicalBody(payload);
  const { name, value } = commandKey(path, body);
  const wire = bodyKey ? canonicalBody({ ...(payload as Record<string, unknown>), idempotency_key: value.key }) : body;
  const result = await requestJson<T>(path, { method: 'POST', signal,
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': value.key }, body: wire });
  if (validate && !validate(result)) throw new ApiError('API 返回了不匹配的操作收据。', 0, 'API_COMMAND_ACK_INVALID');
  storePending(name, pendingCommands(name).filter((item) => item.key !== value.key));
  return result;
}

export function commandJson<T>(path: string, payload: unknown, signal?: AbortSignal): Promise<T> {
  return sendCommand(path, payload, signal, false);
}

/** Agent's existing contract carries the same stable key in its JSON body. */
export function bodyCommandJson<T>(path: string, payload: Record<string, unknown>, signal?: AbortSignal,
  validate?: (value: unknown) => boolean): Promise<T> {
  return sendCommand(path, payload, signal, true, validate);
}
