import type { CanonicalTimeframe } from './marketApi';

const baseUrl = (import.meta.env.VITE_API_BASE_URL ?? 'http://127.0.0.1:8000').replace(/\/+$/, '');

export type FactorCoefficientSummary = { latest_factor_value: number; target_exposure: number; mean: number; stddev: number; positive_ratio: number; direction: 'LONG' | 'SHORT' | 'FLAT' };
export type Factor = { factor_id: string; revision: number; formula: string; family: string; engine_id: string; state: 'VALIDATED' | 'PUBLISHED'; metrics: Record<string, number>; coefficient_summary: FactorCoefficientSummary; coefficient_series: number[]; equity_curve: number[]; trades: Array<{ index: number; direction: string; price: number; exposure: number }>; snapshot_id: string; snapshot_hash: string };
export type FactorRun = { run_id: string; state: string; provider_id: string; instrument_id: string; timeframe: string; snapshot_id: string; snapshot_hash: string; created_at: string; candidates: Factor[]; events: Array<{ sequence: number; type: string; message: string }> };
export type Strategy = { strategy_id: string; revision: number; name: string; state: string; factor_id: string; snapshot_id: string; created_at: string; last_signal: { direction: string; target_exposure: number } };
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
  run_id: string; mode: string; resource_id: string; state: string; factor_id: string;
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
export const createFactorRun = (payload: { provider_id: string; instrument_id: string; timeframe: CanonicalTimeframe; bar_limit: number; engine_id?: string }) => request<{ run?: FactorRun; state?: 'PENDING'; retry_after_ms?: number; message?: string }>('/v1/factor-runs', { method: 'POST', headers: { 'Content-Type': 'application/json', 'Idempotency-Key': crypto.randomUUID() }, body: JSON.stringify(payload) });
export const publishFactor = (factorId: string) => request<{ factor: Factor }>(`/v1/factors/${encodeURIComponent(factorId)}/publish`, { method: 'POST', headers: { 'Idempotency-Key': crypto.randomUUID() } });
export const createStrategy = (factorId: string, name: string) => request<{ strategy: Strategy }>('/v1/strategies', { method: 'POST', headers: { 'Content-Type': 'application/json', 'Idempotency-Key': crypto.randomUUID() }, body: JSON.stringify({ factor_id: factorId, name }) });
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
