import type { CanonicalMarketBar, CanonicalTimeframe, CatalogInstrument } from './marketApi';

const apiBaseUrl = (import.meta.env.VITE_API_BASE_URL ?? 'http://127.0.0.1:8000').replace(/\/+$/, '');

import { ApiError as AgentApiError, requestJson as request, bodyCommandJson } from './http';
import { AgentEventParser } from './agentEventStream';
export { AgentApiError };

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

export type AgentReplayCatalog = {
  provider_id: string;
  data_kind: 'SYNTHETIC_FIXTURE';
  fixture_version: string;
  instruments: CatalogInstrument[];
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

export function createAnalysisSnapshot(payload: {
  provider_id: string;
  instrument_id: string;
  timeframe: CanonicalTimeframe;
  bar_limit: number;
  include_forming_context: boolean;
  refresh: boolean;
}, signal?: AbortSignal): Promise<{ snapshot: AnalysisSnapshot }> {
  return request('/v1/data/snapshots', {
    method: 'POST',
    signal,
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
}

export function getAnalysisSnapshotBars(snapshotId: string, signal?: AbortSignal): Promise<{
  snapshot_id: string;
  bars: CanonicalMarketBar[];
  closed_bar_count: number;
  has_forming_context: boolean;
}> {
  return request(`/v1/data/snapshots/${encodeURIComponent(snapshotId)}/bars`, { signal });
}

export function createAgentRun(workspaceId: string, payload: {
  mode: 'research' | 'paper';
  thread_id: string;
  snapshot_id: string;
  snapshot_hash: string;
  objective: string;
  parent_run_id?: string | null;
  model_provider_id?: string;
  idempotency_key?: string;
}, signal?: AbortSignal): Promise<{ created: boolean; run: AgentRun }> {
  const path = `/v1/workspaces/${encodeURIComponent(workspaceId)}/runs`;
  const valid = (value: unknown) => {
    const receipt = value as { created?: unknown; run?: Partial<AgentRun> } | null;
    const run = receipt?.run;
    return typeof receipt?.created === 'boolean' && typeof run?.run_id === 'string' && Boolean(run.run_id)
      && typeof run.state === 'string' && run.workspace_id === workspaceId && run.mode === payload.mode
      && run.snapshot?.snapshot_id === payload.snapshot_id && run.snapshot?.snapshot_hash === payload.snapshot_hash;
  };
  if (payload.idempotency_key === undefined) return bodyCommandJson(path, payload, signal, valid);
  return request<{ created: boolean; run: AgentRun }>(path, {
    method: 'POST',
    signal,
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  }).then((receipt) => {
    if (!valid(receipt)) throw new AgentApiError('API 返回了不匹配的 Agent 运行收据。', 0, 'API_COMMAND_ACK_INVALID');
    return receipt;
  });
}

export function getAgentRun(runId: string, signal?: AbortSignal): Promise<{ run: AgentRun }> {
  return request(`/v1/runs/${encodeURIComponent(runId)}`, { signal });
}

export type AgentRunSummary = { run_id: string; state: string; created_at: string; updated_at: string;
  model_provider_id: string; instrument_id: string; provider_id: string; timeframe: string };
export const listAgentRuns = (signal?: AbortSignal) => request<{ items: AgentRunSummary[]; total: number }>('/v1/workspaces/local-default/runs?limit=20', { signal });

export function getAgentCapabilities(signal?: AbortSignal): Promise<{
  sources: AgentSourceProfile[];
  replay_catalog?: AgentReplayCatalog;
  model_providers?: AgentModelProvider[];
  active_model_provider_id?: string;
  skills: AgentCapability[];
  mcp: AgentCapability[];
}> {
  return request('/v1/capabilities', { signal });
}

export async function listAgentRunEvents(runId: string, afterEventId?: string, signal?: AbortSignal): Promise<AgentRunEvent[]> {
  const events: AgentRunEvent[] = [];
  const encoder = new TextEncoder();
  let bytes = 0;
  await streamAgentRunEvents(runId, { afterEventId, signal, onEvent: (event) => {
    bytes += encoder.encode(JSON.stringify(event)).byteLength;
    if (events.length >= 2000 || bytes > 4 * 1024 * 1024) throw new AgentApiError('事件历史超过单次读取范围，请使用游标分段读取。', 0, 'AGENT_EVENT_HISTORY_LIMIT');
    events.push(event);
  } });
  return events;
}

/** One bounded connection; callers own resume cursors and reconnection policy. */
export async function streamAgentRunEvents(runId: string, options: AgentEventStreamOptions): Promise<void> {
  const controller = new AbortController();
  const signal = options.signal ? AbortSignal.any([options.signal, controller.signal]) : controller.signal;
  let timeoutKind = '';
  const timeout = (kind: string) => { timeoutKind = kind; controller.abort(); };
  let idle = setTimeout(() => timeout('连接'), 10000);
  const lifetime = setTimeout(() => timeout('会话'), 60000);
  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
  try {
    const after = options.afterEventId ? `?after=${encodeURIComponent(options.afterEventId)}` : '';
    const response = await fetch(`${apiBaseUrl}/v1/runs/${encodeURIComponent(runId)}/events${after}`, {
      headers: { Accept: 'text/event-stream', 'X-Request-ID': crypto.randomUUID() }, signal, cache: 'no-store',
    });
    if (response.status === 204) throw new AgentApiError('Agent 事件流已关闭。', 204, 'AGENT_EVENT_STREAM_CLOSED');
    if (!response.ok) throw new AgentApiError(`Agent 事件流请求失败（HTTP ${response.status}）`, response.status);
    if (response.headers.get('content-type')?.split(';')[0].trim().toLowerCase() !== 'text/event-stream' || !response.body) {
      throw new AgentApiError('Agent 返回了无效的事件流响应。', 0, 'AGENT_EVENT_STREAM_INVALID');
    }
    const parser = new AgentEventParser(runId, options.onEvent);
    reader = response.body.getReader();
    const arm = () => { clearTimeout(idle); idle = setTimeout(() => timeout('读取'), 15000); };
    arm();
    while (true) {
      const { done, value } = await reader.read();
      if (done) { parser.push(undefined, true); return; }
      if (value.byteLength) arm();
      parser.push(value);
    }
  } catch (error) {
    if (options.signal?.aborted) return;
    if (timeoutKind) throw new AgentApiError(`Agent 事件流${timeoutKind}超时。`, 0, 'AGENT_EVENT_STREAM_TIMEOUT');
    if (error instanceof AgentApiError) throw error;
    throw new AgentApiError('无法读取 Agent 事件流。', 0, 'AGENT_EVENT_STREAM_INTERRUPTED');
  } finally {
    clearTimeout(idle); clearTimeout(lifetime); controller.abort();
    if (reader) { void reader.cancel().catch(() => {}); reader.releaseLock(); }
  }
}
