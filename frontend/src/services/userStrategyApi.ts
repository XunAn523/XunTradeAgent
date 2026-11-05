import type { AssetClass } from './marketApi';
import type { TradingAccountBinding, TradingConnection } from './tradingApi';

const baseUrl = (import.meta.env.VITE_API_BASE_URL ?? 'http://127.0.0.1:8000').replace(/\/+$/, '');

export type StrategySourceIssue = { path: string; message: string };
export type UserStrategyDraft = {
  source_format: 'PYTHON' | 'JSON';
  source_text: string;
  canonical_definition: Record<string, unknown> | null;
  validation_state: 'DRAFT' | 'VALIDATED' | 'INVALID';
  validation_errors: StrategySourceIssue[];
  validation_hash: string | null;
  created_at: string;
  updated_at: string;
};
export type UserStrategyRevision = {
  strategy_id: string;
  revision: number;
  source_format: 'PYTHON' | 'JSON';
  source_text: string;
  canonical_definition: Record<string, unknown>;
  compiler_id: string;
  compiler_version: string;
  validation_hash: string;
  revision_hash: string;
  state: 'PUBLISHED' | 'REVOKED';
  created_at: string;
};
export type UserStrategyBinding = {
  binding_id: string;
  strategy_id: string;
  revision: number;
  channel: 'RESEARCH' | 'PAPER' | 'LIVE';
  connection_id: string | null;
  account_binding_id: string | null;
  state: 'PENDING' | 'VALID' | 'REVOKED';
  route_preview: Record<string, unknown>;
  approved_at: string | null;
  created_at: string;
  updated_at: string;
};
export type UserStrategySummary = {
  strategy_id: string;
  name: string;
  state: 'DRAFT' | 'ACTIVE' | 'PAUSED' | 'ARCHIVED';
  current_revision: number | null;
  draft_validation_state: 'DRAFT' | 'VALIDATED' | 'INVALID';
  updated_at: string;
};
export type UserStrategy = UserStrategySummary & {
  created_at: string;
  draft: UserStrategyDraft;
  revisions: UserStrategyRevision[];
  bindings: UserStrategyBinding[];
};

export class UserStrategyApiError extends Error {
  constructor(message: string, readonly status: number) { super(message); this.name = 'UserStrategyApiError'; }
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  let response: Response;
  try {
    response = await fetch(`${baseUrl}${path}`, { ...init, headers: { Accept: 'application/json', ...init.headers } });
  } catch {
    throw new UserStrategyApiError('无法连接策略编排 API，请确认后端已经启动。', 0);
  }
  const body = await response.json().catch(() => ({})) as T & { detail?: string | { msg?: string }[]; error?: { message?: string } };
  if (!response.ok) {
    const detail = Array.isArray(body.detail) ? body.detail.map((issue) => issue.msg ?? '字段无效').join('；') : body.detail;
    throw new UserStrategyApiError(detail ?? body.error?.message ?? `请求失败（HTTP ${response.status}）。`, response.status);
  }
  return body;
}

export const listUserStrategies = () => request<{ strategies: UserStrategySummary[] }>('/v1/user-strategies');
export const getUserStrategy = (strategyId: string) => request<{ strategy: UserStrategy }>(`/v1/user-strategies/${encodeURIComponent(strategyId)}`);
export const createUserStrategy = (name: string) => request<{ strategy: UserStrategy }>('/v1/user-strategies', {
  method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name }),
});
export const saveUserStrategyDraft = (strategyId: string, sourceText: string) => request<{ strategy: UserStrategy }>(`/v1/user-strategies/${encodeURIComponent(strategyId)}/draft`, {
  method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ source_text: sourceText }),
});
export const validateUserStrategy = (strategyId: string) => request<{ strategy: UserStrategy; validation: { valid: boolean; errors: StrategySourceIssue[]; validation_hash: string | null } }>(`/v1/user-strategies/${encodeURIComponent(strategyId)}/validate`, { method: 'POST' });
export const publishUserStrategy = (strategyId: string) => request<{ strategy: UserStrategy }>(`/v1/user-strategies/${encodeURIComponent(strategyId)}/publish`, { method: 'POST' });
export const setUserStrategyState = (strategyId: string, state: 'ACTIVE' | 'PAUSED' | 'ARCHIVED') => request<{ strategy: UserStrategy }>(`/v1/user-strategies/${encodeURIComponent(strategyId)}/state`, {
  method: 'PATCH', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ state }),
});
export const bindUserStrategy = (strategyId: string, revision: number, payload: {
  channel: 'RESEARCH' | 'PAPER' | 'LIVE'; connection_id: string | null; account_binding_id: string | null; asset_class: AssetClass | null;
}) => request<{ strategy: UserStrategy; route_preview: Record<string, unknown> }>(`/v1/user-strategies/${encodeURIComponent(strategyId)}/revisions/${revision}/binding`, {
  method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload),
});

export type StrategyRouteCatalog = { connections: TradingConnection[]; accounts: TradingAccountBinding[] };

export type UserStrategyEvaluation = {
  run_id: string;
  input: { strategy_id: string; revision: number; snapshot_id: string; as_of: string };
  result: { state: 'SUCCEEDED' | 'UNAVAILABLE' | 'FAILED'; action?: string; reason?: string; message?: string;
    target_exposure: number | null; stop_loss_price: number | null; take_profit_price: number | null;
    factor_context?: Record<string, number | null>;
    factor_references?: Record<string, { factor_id: string; revision: number; evaluator_version: string; formula_hash: string; validation_report_id: string }>;
    result_hash: string; evaluator_version?: string; channel: 'RESEARCH' };
  created_at: string;
};

export const evaluateUserStrategy = (strategyId: string, revision: number, payload: {
  snapshot_id: string; as_of: string | null; position: { version: string; quantity: number; cash: number };
}, signal: AbortSignal) => request<{ run: UserStrategyEvaluation }>(`/v1/user-strategies/${encodeURIComponent(strategyId)}/revisions/${revision}/evaluate`, {
  method: 'POST', signal, headers: { 'Content-Type': 'application/json', 'Idempotency-Key': crypto.randomUUID() }, body: JSON.stringify(payload),
});

export const getUserStrategyEvaluation = (runId: string, signal: AbortSignal) => request<{ run: UserStrategyEvaluation }>(`/v1/user-strategies/evaluation-runs/${encodeURIComponent(runId)}`, { signal });
