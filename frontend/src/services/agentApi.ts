import type { CanonicalMarketBar, CanonicalTimeframe } from './marketApi';

const apiBaseUrl = (import.meta.env.VITE_API_BASE_URL ?? 'http://127.0.0.1:8000').replace(/\/+$/, '');

type ApiErrorPayload = { error?: { code?: string; message?: string } };

export class AgentApiError extends Error {
  constructor(message: string, readonly status: number, readonly code?: string) {
    super(message);
    this.name = 'AgentApiError';
  }
}

export type AgentSourceProfile = {
  provider_id: string;
  source_profile: 'REPLAY_DECISION' | 'LIVE_OBSERVATION' | 'LIVE_VERIFIED';
  analysis_mode: string;
  replayability: 'REPLAYABLE' | 'EPHEMERAL';
  allowed_run_modes: Array<'research' | 'paper'>;
  allow_forming_context: boolean;
  allow_factor_signal: boolean;
  allow_order_intent: boolean;
};

export type AnalysisSnapshot = AgentSourceProfile & {
  snapshot_id: string;
  snapshot_hash: string;
  input_hash: string;
  instrument_id: string;
  asset_class: string;
  venue_id: string;
  timeframe: CanonicalTimeframe;
  as_of: string;
  observed_at: string;
  cache_state: string;
  quality_status: string;
  symbol_mapping_version: string;
  transformer_version: string;
  closed_bar_count: number;
  has_forming_context: boolean;
  fixture_version: string | null;
  artifact_sha256: string | null;
};

export type AgentDiagnosis = {
  trend: { direction: string; label: string; ema_fast: string; ema_slow: string };
  market_structure: string;
  volatility: { label: string; atr_14: string };
  key_levels: { support: string; resistance: string };
  confidence: number;
  quality: string;
  evidence: AgentReasoningNode[];
};

export type AgentReasoningNode = {
  node_id: string;
  question: string;
  answer: string;
  reason: string;
  bar_range?: string;
};

export type AgentDecision = {
  stance: string;
  trade_action: string;
  confidence: number;
  decision_trace: AgentReasoningNode[];
};

export type AgentTradeSignal = {
  signal_id: string;
  status: 'observation_only' | 'research_only' | 'paper_candidate';
  instrument_id: string;
  trade_action: string;
  entry_price: string | null;
  stop_loss_price: string | null;
  protection_mode: 'PRICE' | 'NO_STOP';
  take_profits: string[];
  risk_budget: { amount: string; currency: string };
  confidence: number;
};

export type AgentRun = {
  run_id: string;
  workspace_id: string;
  mode: 'research' | 'paper';
  state: string;
  parent_run_id: string | null;
  model_provider_id: string;
  snapshot: AnalysisSnapshot;
  diagnosis: AgentDiagnosis | null;
  decision: AgentDecision | null;
  signal: AgentTradeSignal | null;
  error: { code: string; message: string; detail?: string } | null;
};

export type AgentRunEvent = {
  event_id: string;
  run_id: string;
  sequence: number;
  timestamp: string;
  type: string;
  correlation_id: string;
  payload: Record<string, unknown>;
};

export type AgentCapability = {
  name: string;
  kind?: 'skill';
  allowed_tools?: string[];
  output?: string;
  creates_order: boolean;
  status?: 'reserved';
};

export type AgentEventStreamOptions = {
  afterEventId?: string;
  signal?: AbortSignal;
  onEvent: (event: AgentRunEvent) => void;
};

export type AgentModelProvider = {
  provider_id: string;
  adapter: string;
  base_url?: string;
  model?: string;
  json_mode?: 'auto' | 'json_object' | 'prompt_only';
  capabilities?: {
    streaming: 'REQUIRED' | 'SUPPORTED' | 'NONE';
    tool_loop: 'AVAILABLE' | 'SERVER_ORCHESTRATED';
    visible_output: 'STREAMED' | 'FINAL_ONLY';
  };
  credential_configured: boolean;
};

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  let response: Response;
  try {
    response = await fetch(`${apiBaseUrl}${path}`, {
      ...init,
      headers: { Accept: 'application/json', ...init.headers },
    });
  } catch {
    throw new AgentApiError('无法连接 Agent API。请确认后端已在 http://127.0.0.1:8000 启动。', 0);
  }
  const payload = await response.json().catch(() => ({})) as T & ApiErrorPayload;
  if (!response.ok) {
    throw new AgentApiError(
      payload.error?.message ?? `Agent API 请求失败（HTTP ${response.status}）`,
      response.status,
      payload.error?.code,
    );
  }
  return payload;
}

export function createAnalysisSnapshot(payload: {
  provider_id: string;
  instrument_id: string;
  timeframe: CanonicalTimeframe;
  bar_limit: number;
  include_forming_context: boolean;
  refresh: boolean;
}): Promise<{ snapshot: AnalysisSnapshot }> {
  return request('/v1/data/snapshots', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
}

export function getAnalysisSnapshotBars(snapshotId: string): Promise<{
  snapshot_id: string;
  bars: CanonicalMarketBar[];
  closed_bar_count: number;
  has_forming_context: boolean;
}> {
  return request(`/v1/data/snapshots/${encodeURIComponent(snapshotId)}/bars`);
}

export function createAgentRun(workspaceId: string, payload: {
  mode: 'research' | 'paper';
  thread_id: string;
  snapshot_id: string;
  snapshot_hash: string;
  objective: string;
  parent_run_id?: string | null;
  model_provider_id?: string;
  idempotency_key: string;
}): Promise<{ created: boolean; run: AgentRun }> {
  return request(`/v1/workspaces/${encodeURIComponent(workspaceId)}/runs`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
}

export function getAgentRun(runId: string): Promise<{ run: AgentRun }> {
  return request(`/v1/runs/${encodeURIComponent(runId)}`);
}

export function getAgentCapabilities(): Promise<{
  sources: AgentSourceProfile[];
  model_providers?: AgentModelProvider[];
  active_model_provider_id?: string;
  skills: AgentCapability[];
  mcp: AgentCapability[];
}> {
  return request('/v1/capabilities');
}

export async function listAgentRunEvents(runId: string, afterEventId?: string): Promise<AgentRunEvent[]> {
  let response: Response;
  try {
    const after = afterEventId ? `?after=${encodeURIComponent(afterEventId)}` : '';
    response = await fetch(`${apiBaseUrl}/v1/runs/${encodeURIComponent(runId)}/events${after}`, {
      headers: { Accept: 'text/event-stream' },
    });
  } catch {
    throw new AgentApiError('无法连接 Agent 事件流。', 0);
  }
  if (!response.ok) {
    throw new AgentApiError(`Agent 事件流请求失败（HTTP ${response.status}）`, response.status);
  }
  const text = await response.text();
  return text
    .split(/\r?\n\r?\n/)
    .map((block) => block.split(/\r?\n/).find((line) => line.startsWith('data: '))?.slice(6))
    .filter((data): data is string => Boolean(data))
    .map((data) => JSON.parse(data) as AgentRunEvent);
}

/** Read the live SSE response incrementally instead of waiting for a replay. */
export async function streamAgentRunEvents(runId: string, options: AgentEventStreamOptions): Promise<void> {
  let response: Response;
  try {
    const after = options.afterEventId ? `?after=${encodeURIComponent(options.afterEventId)}` : '';
    response = await fetch(`${apiBaseUrl}/v1/runs/${encodeURIComponent(runId)}/events${after}`, {
      headers: { Accept: 'text/event-stream' },
      signal: options.signal,
    });
  } catch (error) {
    if (options.signal?.aborted) return;
    throw new AgentApiError(error instanceof Error ? error.message : '无法连接 Agent 事件流。', 0);
  }
  if (!response.ok) {
    throw new AgentApiError(`Agent 事件流请求失败（HTTP ${response.status}）`, response.status);
  }
  if (!response.body) return;

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) return;
      buffer += decoder.decode(value, { stream: true }).replace(/\r\n/g, '\n');
      let boundary = buffer.indexOf('\n\n');
      while (boundary >= 0) {
        const block = buffer.slice(0, boundary);
        buffer = buffer.slice(boundary + 2);
        const data = block.split('\n').find((line) => line.startsWith('data: '))?.slice(6);
        if (data) options.onEvent(JSON.parse(data) as AgentRunEvent);
        boundary = buffer.indexOf('\n\n');
      }
    }
  } catch (error) {
    if (options.signal?.aborted) return;
    throw error;
  } finally {
    reader.releaseLock();
  }
}
