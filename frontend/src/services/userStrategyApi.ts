import type { AssetClass } from './marketApi';
import type { TradingAccountBinding, TradingConnection } from './tradingApi';

import { requestJson as request } from './http';
export { ApiError as UserStrategyApiError } from './http';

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

export const listUserStrategies = (signal?: AbortSignal) => request<{ strategies: UserStrategySummary[] }>('/v1/user-strategies', { signal });
export const getUserStrategy = (strategyId: string, signal?: AbortSignal) => request<{ strategy: UserStrategy }>(`/v1/user-strategies/${encodeURIComponent(strategyId)}`, { signal });
export const createUserStrategy = (name: string, signal?: AbortSignal) => request<{ strategy: UserStrategy }>('/v1/user-strategies', {
  method: 'POST', signal, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name }),
});
export const saveUserStrategyDraft = (strategyId: string, sourceText: string, signal?: AbortSignal) => request<{ strategy: UserStrategy }>(`/v1/user-strategies/${encodeURIComponent(strategyId)}/draft`, {
  method: 'PUT', signal, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ source_text: sourceText }),
});
export const validateUserStrategy = (strategyId: string, signal?: AbortSignal) => request<{ strategy: UserStrategy; validation: { valid: boolean; errors: StrategySourceIssue[]; validation_hash: string | null } }>(`/v1/user-strategies/${encodeURIComponent(strategyId)}/validate`, { method: 'POST', signal });
export const publishUserStrategy = (strategyId: string, signal?: AbortSignal) => request<{ strategy: UserStrategy }>(`/v1/user-strategies/${encodeURIComponent(strategyId)}/publish`, { method: 'POST', signal });
export const setUserStrategyState = (strategyId: string, state: 'ACTIVE' | 'PAUSED' | 'ARCHIVED', signal?: AbortSignal) => request<{ strategy: UserStrategy }>(`/v1/user-strategies/${encodeURIComponent(strategyId)}/state`, {
  method: 'PATCH', signal, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ state }),
});
export const bindUserStrategy = (strategyId: string, revision: number, payload: {
  channel: 'RESEARCH' | 'PAPER' | 'LIVE'; connection_id: string | null; account_binding_id: string | null; asset_class: AssetClass | null;
}, signal?: AbortSignal) => request<{ strategy: UserStrategy; route_preview: Record<string, unknown> }>(`/v1/user-strategies/${encodeURIComponent(strategyId)}/revisions/${revision}/binding`, {
  method: 'POST', signal, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload),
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
