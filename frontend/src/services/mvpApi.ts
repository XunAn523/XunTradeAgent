import type { CanonicalTimeframe } from './marketApi';

const baseUrl = (import.meta.env.VITE_API_BASE_URL ?? 'http://127.0.0.1:8000').replace(/\/+$/, '');

export type FactorCoefficientSummary = { latest_factor_value: number; target_exposure: number; mean: number; stddev: number; positive_ratio: number; direction: 'LONG' | 'SHORT' | 'FLAT' };
export type Factor = { factor_id: string; revision: number; formula: string; family: string; engine_id: string; state: 'DRAFT' | 'VALIDATED' | 'PUBLISHED' | 'REVOKED'; validation_origin?: string; validation_state?: string; can_publish?: boolean; metrics: Record<string, number>; coefficient_summary: FactorCoefficientSummary; coefficient_series: number[]; equity_curve: number[]; trades: Array<{ index: number; direction: string; price: number; exposure: number }>; snapshot_id: string; snapshot_hash: string };
export type FactorTraining = {
  state: string;
  phase?: 'SNAPSHOT_FROZEN' | 'FEATURE_BUILDING' | 'TRAINING' | 'CANDIDATE_ASSEMBLY' | 'COMPLETED' | string;
  current_step?: number;
  train_steps?: number;
  progress_pct?: number;
  best_score?: number;
  best_formula?: string | null;
  message?: string;
  history?: Record<string, number[]>;
  log_tail?: string[];
};
export type FactorRun = {
  run_id: string; state: string; provider_id: string; instrument_id: string; timeframe: string;
  snapshot_id: string; snapshot_hash: string; created_at: string; candidates: Factor[];
  events: Array<{ sequence: number; type: string; message: string }>;
  engine_id?: string; train_steps?: number; training?: FactorTraining; message?: string;
};
export type StrategyRiskRules = {
  max_target_exposure: number;
  stop_loss_price: string | null;
  take_profit_price: string | null;
  time_in_force: 'DAY' | 'GTC';
};
export type StrategySignal = {
  schema_version: string;
  signal_id: string;
  strategy_id: string;
  strategy_revision: number;
  factor_id: string;
  provider_id: string;
  instrument_id: string;
  asset_class: string;
  timeframe: string;
  snapshot_id: string;
  snapshot_hash: string;
  bar_open_time: string;
  bar_revision: number;
  action: 'ENTER_LONG' | 'ENTER_SHORT' | 'EXIT_TO_FLAT';
  side: 'BUY' | 'SELL' | null;
  position_effect: 'OPEN' | 'CLOSE';
  order_type: 'MARKET';
  target_exposure: number;
  stop_loss_price: string | null;
  take_profit_price: string | null;
  time_in_force: 'DAY' | 'GTC';
  confidence: number;
  expires_at: string;
  execution_scope: 'RESEARCH';
  status: 'RESEARCH_ONLY';
  generated_at: string;
};
export type Strategy = {
  strategy_id: string; revision: number; name: string; state: 'DRAFT' | 'ACTIVE' | 'PAUSED' | 'ARCHIVED';
  revision_state: string; deployment_channel: 'RESEARCH'; factor_id: string; factor_revision: number;
  snapshot_id: string; snapshot_hash: string; provider_id: string; instrument_id: string; asset_class: string; timeframe: string;
  entry_rules: Record<string, unknown>; exit_rules: Record<string, unknown>; risk_rules: StrategyRiskRules;
  revision_note: string | null; created_at: string; updated_at: string; last_evaluated_at: string | null; last_signal_at: string | null;
  last_signal: StrategySignal | null; signal_count: number; recent_signals: StrategySignal[];
};
export type BacktestTrade = {
  sequence: number;
  index: number;
  open_time: string;
  side: 'BUY' | 'SELL';
  direction: 'LONG' | 'SHORT' | 'FLAT';
  quantity: number;
  price: number;
  notional: number;
  target_exposure: number;
  position_before: number;
  position_after: number;
  cash_before: number;
  cash_after: number;
};
export type Backtest = {
  run_id: string; mode: string; resource_id: string; state: string; factor_id: string; strategy_revision: number | null;
  snapshot_id: string; snapshot_hash: string; initial_cash: number; initial_position: number;
  final_cash: number; final_position: number; metrics: Record<string, number>; equity_curve: number[];
  trades: BacktestTrade[]; created_at: string; fill_policy: string;
  execution_assumptions: Record<string, string>;
};
export type FactorEngine = { engine_id: string; display_name: string; status: 'READY' | 'UNAVAILABLE'; capabilities: string[]; requirements: string[]; message: string };

export class MvpApiError extends Error {
  constructor(message: string, readonly status: number) { super(message); }
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  let response: Response;
  try {
    response = await fetch(`${baseUrl}${path}`, { ...init, headers: { Accept: 'application/json', ...init.headers } });
  } catch { throw new MvpApiError('无法连接 MVP API，请确认后端已启动。', 0); }
  const body = await response.json().catch(() => ({})) as T & { detail?: string; error?: { message?: string } };
  if (!response.ok) throw new MvpApiError(body.detail ?? body.error?.message ?? `请求失败（HTTP ${response.status}）`, response.status);
  return body;
}

export const listFactors = () => request<{ factors: Factor[] }>('/v1/factors');
export const listFactorEngines = () => request<{ engines: FactorEngine[] }>('/v1/factor-engines');
export const listStrategies = () => request<{ strategies: Strategy[] }>('/v1/strategies');
export const getWorkspaceOverview = () => request<{ overview: { factor_runs: number; factors: number; published_factors: number; strategies: number; backtests: number; updated_at: string } }>('/v1/workspace/overview');
export type CreateFactorRunPayload = { provider_id: string; instrument_id: string; timeframe: CanonicalTimeframe; bar_limit: number; engine_id?: string; train_steps?: number };
export const createFactorRun = (payload: CreateFactorRunPayload, idempotencyKey = crypto.randomUUID()) => request<{ run?: FactorRun; state?: 'PENDING'; retry_after_ms?: number; message?: string }>('/v1/factor-runs', { method: 'POST', headers: { 'Content-Type': 'application/json', 'Idempotency-Key': idempotencyKey }, body: JSON.stringify(payload) });
export const getFactorRun = (runId: string) => request<{ run: FactorRun }>(`/v1/factor-runs/${encodeURIComponent(runId)}`);
export const getActiveFactorRun = () => request<{ run: FactorRun | null }>('/v1/factor-runs/active');
export const cancelFactorRun = (runId: string) => request<{ run: FactorRun }>(`/v1/factor-runs/${encodeURIComponent(runId)}/cancel`, { method: 'POST' });
export const publishFactor = (factorId: string) => request<{ factor: Factor }>(`/v1/factors/${encodeURIComponent(factorId)}/publish`, { method: 'POST', headers: { 'Idempotency-Key': crypto.randomUUID() } });
export const deleteFactor = (factorId: string) => request<{ factor: { factor_id: string; state: 'REVOKED' } }>(`/v1/factors/${encodeURIComponent(factorId)}`, { method: 'DELETE' });
export const createStrategy = (payload: {
  factor_id: string; name: string; max_target_exposure: number; stop_loss_price: number | null;
  take_profit_price: number | null; time_in_force: 'DAY' | 'GTC';
}) => request<{ strategy: Strategy }>('/v1/strategies', { method: 'POST', headers: { 'Content-Type': 'application/json', 'Idempotency-Key': crypto.randomUUID() }, body: JSON.stringify(payload) });
export const getStrategy = (strategyId: string) => request<{ strategy: Strategy }>(`/v1/strategies/${encodeURIComponent(strategyId)}`);
export const setStrategyState = (strategyId: string, state: 'ACTIVE' | 'PAUSED' | 'ARCHIVED') => request<{ strategy: Strategy }>(`/v1/strategies/${encodeURIComponent(strategyId)}/state`, { method: 'PATCH', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ state }) });
export const createStrategyRevision = (strategyId: string, payload: {
  factor_id: string; max_target_exposure: number; stop_loss_price: number | null; take_profit_price: number | null;
  time_in_force: 'DAY' | 'GTC'; revision_note: string;
}) => request<{ strategy: Strategy }>(`/v1/strategies/${encodeURIComponent(strategyId)}/revisions`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) });
export const evaluateStrategy = (strategyId: string) => request<{ strategy?: Strategy; state?: 'PENDING'; retry_after_ms?: number; message?: string }>(`/v1/strategies/${encodeURIComponent(strategyId)}/evaluate`, { method: 'POST' });
export const createBacktest = (
  mode: 'factor' | 'strategy', resourceId: string, initialCash: number, initialPosition: number,
) => request<{ run: Backtest }>('/v1/backtest-runs', {
  method: 'POST',
  headers: { 'Content-Type': 'application/json', 'Idempotency-Key': crypto.randomUUID() },
  body: JSON.stringify({
    mode,
    resource_id: resourceId,
    initial_cash: initialCash,
    initial_position: initialPosition,
  }),
});
