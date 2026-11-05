/** Shared JSON transport: cancellation, bounded IO and durable command retries. */
const baseUrl = (import.meta.env.VITE_API_BASE_URL ?? 'http://127.0.0.1:8000').replace(/\/+$/, '');

export class ApiError extends Error {
  constructor(message: string, readonly status: number) { super(message); this.name = 'ApiError'; }
}

async function fetchResponse(path: string, init: RequestInit = {}): Promise<Response> {
  const headers = new Headers(init.headers);
  headers.set('Accept', 'application/json');
  headers.set('X-Request-ID', crypto.randomUUID());
  const signal = init.signal ? AbortSignal.any([init.signal, AbortSignal.timeout(15000)]) : AbortSignal.timeout(15000);
  let response: Response;
  try { response = await fetch(`${baseUrl}${path}`, { ...init, signal, headers }); }
  catch {
    if (init.signal?.aborted) throw new DOMException('请求已取消', 'AbortError');
    throw new ApiError(signal.aborted ? '请求超时，可重试同一操作。' : '无法连接 API，请确认服务状态。', 0);
  }
  if (!response.ok) {
    const body = await response.json().catch(() => null) as { detail?: unknown; error?: { message?: string } } | null;
    const detail = typeof body?.detail === 'string' ? body.detail : Array.isArray(body?.detail)
      ? body.detail.map((item: { msg?: string }) => item.msg ?? '字段无效').join('；') : body?.error?.message;
    throw new ApiError(detail ?? `请求失败（HTTP ${response.status}）`, response.status);
  }
  return response;
}

export async function requestJson<T>(path: string, init: RequestInit = {}): Promise<T> {
  const response = await fetchResponse(path, init);
  try { return await response.json() as T; }
  catch { throw new ApiError('API 返回了无效的 JSON 响应。', 0); }
}

export async function requestBlob(path: string, init: RequestInit = {}): Promise<Blob> {
  return (await fetchResponse(path, init)).blob();
}

const memoryKeys = new Map<string, { body: string; key: string }>();

function commandKey(path: string, body: string) {
  const name = `xuntradeagent.pending:${path}`;
  let prior = memoryKeys.get(name);
  try { prior = JSON.parse(sessionStorage.getItem(name) ?? 'null') ?? prior; } catch { /* In-memory retry still works. */ }
  const value = prior?.body === body ? prior : { body, key: crypto.randomUUID() };
  memoryKeys.set(name, value);
  try { sessionStorage.setItem(name, JSON.stringify(value)); } catch { /* Storage may be disabled. */ }
  return { name, value };
}

export async function commandJson<T>(path: string, payload: unknown, signal?: AbortSignal): Promise<T> {
  const body = JSON.stringify(payload);
  const { name, value } = commandKey(path, body);
  const result = await requestJson<T>(path, { method: 'POST', signal,
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': value.key }, body });
  if (memoryKeys.get(name)?.key === value.key) {
    memoryKeys.delete(name);
    try {
      const stored = JSON.parse(sessionStorage.getItem(name) ?? 'null') as { key?: string } | null;
      if (stored?.key === value.key) sessionStorage.removeItem(name);
    } catch { /* Storage may be disabled. */ }
  }
  return result;
}
