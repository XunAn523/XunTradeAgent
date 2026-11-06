import { commandJson, requestJson } from './http';

export type PaperCapabilities = { enabled: boolean; persistent: boolean; channel: 'PAPER'; account_alias: string; history_limit: number };
export type PaperBinding = { binding_id: string; strategy_id: string; strategy_name?: string; strategy_revision: number; state: 'ACTIVE' | 'PAUSED';
  revision_hash: string; provider_id: string; instrument_id: string; timeframe: string; seed_snapshot_id: string; seed_snapshot_hash: string; effective_from: string };
export type PaperSignalSummary = { signal_id: string; binding_id: string; strategy_id: string; strategy_revision: number; dataset_snapshot_id: string;
  open_time: string; processed_at: string; bar_revision: number; state: string; reason: string | null; order_id: string | null; input_hash: string; result_hash: string };
export type PaperSignal = PaperSignalSummary & { input: Record<string, unknown>; result: Record<string, unknown> };
export const getPaperCapabilities = (_key: string, signal: AbortSignal) => requestJson<PaperCapabilities>('/v1/paper-strategies/capabilities', { signal });
export const getPaperBindings = (offset: string, signal: AbortSignal) => requestJson<{ enabled: boolean; bindings: PaperBinding[]; total: number }>(`/v1/paper-strategies?limit=20&offset=${offset}`, { signal });
export const getPaperBinding = async (id: string, signal: AbortSignal) => (await requestJson<{ binding: PaperBinding }>(`/v1/paper-strategies/${encodeURIComponent(id)}`, { signal })).binding;
export const enablePaper = (payload: { strategy_id: string; revision: number; seed_snapshot_id: string }, signal: AbortSignal) => commandJson<{ binding: PaperBinding }>('/v1/paper-strategies', payload, signal);
export const changePaperState = (id: string, state: PaperBinding['state'], signal: AbortSignal) => commandJson<{ binding: PaperBinding }>(`/v1/paper-strategies/${encodeURIComponent(id)}/state`, { state }, signal);
export const getPaperSignals = (key: string, signal: AbortSignal) => {
  const [id, offset] = key.split(':');
  return requestJson<{ signals: PaperSignalSummary[]; total: number }>(`/v1/paper-strategies/${encodeURIComponent(id)}/signals?limit=20&offset=${offset}`, { signal });
};
export const getPaperSignal = async (id: string, signal: AbortSignal) => (await requestJson<{ signal: PaperSignal }>(`/v1/paper-strategies/signals/${encodeURIComponent(id)}`, { signal })).signal;
