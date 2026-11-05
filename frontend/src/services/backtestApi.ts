import { commandJson, requestJson, requestBlob } from './http';

export type ReplayMode = 'FACTOR' | 'USER_STRATEGY';
export type ReplayRequest = {
  mode: ReplayMode; resource_id: string; revision: number; snapshot_id: string;
  scope: 'FACTOR_HOLDOUT_REPLAY' | 'EXPLORATORY'; initial_position: string;
  execution?: Record<string, string | number>;
};
export type ReplayTrade = {
  sequence: number; side: string; quantity: string; price: string; notional: string; fees: string;
  cash_before: string; cash_after: string; quantity_before: string; quantity_after: string;
  execution_at: string | null; execution_bar: string; reason: string; timing: string;
};
export type ReplayReport = {
  schema_version: string; engine_version: string; request: ReplayRequest;
  scope: { interpretation: string; independent_test: boolean };
  snapshot: { snapshot_id: string; snapshot_hash: string; provenance: Record<string, unknown> };
  resource: Record<string, unknown>;
  metrics: Record<string, number | string | null>;
  execution_config: Record<string, string | number>;
  sampling: { timeframe: string; annual_periods: number };
  reproduction: { matched: boolean; original_engine: string } | null;
  equity_curve: number[]; trades: ReplayTrade[]; rejected: Array<{ index: number; reason: string; side: string }>;
  decisions: Array<Record<string, unknown>>; observations: Array<Record<string, unknown>>;
  final_cash: string; final_position: string;
};
export type ReplayRun = {
  run_id: string; state: string; request: ReplayRequest; report: ReplayReport | null;
  result_hash: string | null; error_reason: string | null; attempt_count: number; cancel_requested: boolean; created_at: string;
};
export const isReplayTerminal = (run: ReplayRun) => ['SUCCEEDED', 'FAILED', 'CANCELLED', 'BUDGET_EXHAUSTED'].includes(run.state);
export const createReplay = (payload: ReplayRequest, signal?: AbortSignal) => commandJson<{ run: ReplayRun }>('/v1/versioned-backtests', payload, signal);
export const getReplay = async (id: string, signal: AbortSignal) => {
  const path = `/v1/versioned-backtests/${encodeURIComponent(id)}`;
  const { run } = await requestJson<{ run: ReplayRun }>(`${path}?include_report=false`, { signal });
  return isReplayTerminal(run) && run.state === 'SUCCEEDED' ? (await requestJson<{ run: ReplayRun }>(path, { signal })).run : run;
};
export const listReplays = (signal?: AbortSignal) => requestJson<{ items: ReplayRun[]; total: number }>('/v1/versioned-backtests?limit=20', { signal });
export const cancelReplay = (id: string, signal?: AbortSignal) => commandJson<{ run: ReplayRun }>(`/v1/versioned-backtests/${encodeURIComponent(id)}/cancel`, {}, signal);
export const downloadReplayReport = (id: string, signal: AbortSignal) => requestBlob(`/v1/versioned-backtests/${encodeURIComponent(id)}/report`, { signal });
