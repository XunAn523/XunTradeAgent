import { commandJson, requestJson } from './http';

export type MiningRequest = Record<string, unknown> & { research_series_id: string; snapshot_id?: string; source?: { provider_id: string; instrument_id: string; timeframe: string; max_bars: number } };
export type MiningRun = {
  run_id: string; request_hash: string; request: MiningRequest; state: string; stage: string;
  snapshot_id: string | null; trial_count: number; attempt_count: number; cancel_requested: boolean;
  resources?: { maximum_rss_bytes: number; elapsed_ms: number };
  summary: { prepared_samples?: { bars: number; train: number; validation: number; holdout: number }; validated_count?: number; registered?: Array<{ factor_id: string; revision: number; validation_report_id: string; passed: boolean }>; [key: string]: unknown };
  error: { reason?: string } | null;
};
export type MiningSummary = Omit<MiningRun, 'request'> & { research_series_id: string };
export type IC = { status: string; time_series_pearson_ic: number | null; time_series_spearman_ic: number | null; paired_samples: number; mask_hash?: string };
export type CostResult = { metrics: Record<string, number | string | null>; equity_curve: number[]; engine_version: string };
export type Selection = { passed_selection: boolean; reasons: string[]; train: IC; validation: IC; mapping: Record<string, unknown>; validation_cost?: CostResult };
export type TrialSummary = { sequence: number; status: string; factor_id: string | null; factor_revision: number | null; validation_id: string | null;
  summary_json: { formula?: string; kind?: string; parameters?: Record<string, number>; reason?: string; numeric_reasons?: unknown;
    selection_summary?: Omit<Selection, 'validation_cost'> & { validation_cost?: Record<string, number | string | null> };
    duplicate_summary?: unknown[]; duplicate_of?: number } };
export type TrialDetail = { sequence: number; formula?: string; status: string; reason?: string; values?: Array<number | null>; valid_mask?: boolean[];
  selection?: Selection; duplicate_comparisons?: unknown[]; definition?: Record<string, unknown>; [key: string]: unknown };
export type FactorSummary = { factor_id: string; revision: number; canonical_name: string; state: string; validation_state: string; validation_origin: string; validation_id: string | null; passed: boolean | null; report_scope: string | null };
export type FactorDetail = FactorSummary & { formula_text: string; engine_id: string; evaluator_version: string; feature_hash: string; operator_hash: string;
  formula_hash: string; dataset_snapshot_id: string; report_hash: string | null; publication_state: string | null;
  can_publish: boolean; publication_reasons: string[]; execution_definition: Record<string, unknown>; mapping_json: Record<string, unknown>;
  report_metrics: { passed: boolean; reasons: string[]; holdout: IC; trial_count: number; costs: { validation?: CostResult; holdout?: CostResult }; protocol: unknown } | null;
  revision_metrics: { run_id: string; trial_sequence: number; [key: string]: unknown } };
export type FactorReferences = { items: Array<{ kind: string; strategy_id: string; strategy_revision: number; alias: string | null; name: string; state: string }>; total: number; offset: number; limit: number };
export type MiningPreflight = { state: string; reason?: string; can_create: boolean; frozen_request?: MiningRequest; warnings?: string[];
  configured_attempts?: number; request_hash?: string; preview_hash?: string;
  snapshot?: { snapshot_id: string; snapshot_hash: string; provenance: Record<string, unknown> };
  preflight?: { formal_ready: boolean; bar_count: number; protocol_hash: string; reasons: string[];
    segments: Record<string, { start: string; end_exclusive: string | null; effective_samples: number; minimum_samples: number; coverage: number }>; excluded: unknown[] } };

export const isMiningTerminal = (run: Pick<MiningRun, 'state'>) => ['SUCCEEDED', 'FAILED', 'CANCELLED', 'BUDGET_EXHAUSTED'].includes(run.state);
export const miningCapabilities = (signal: AbortSignal) => requestJson<{ formal_mining_enabled: boolean; durable_queue_enabled: boolean; engines: Array<{ engine_id: string; protocol_status: string; runtime_status?: string }>; registry: unknown }>('/v1/factor-mining/capabilities', { signal });
export const preflightMining = (payload: MiningRequest, signal: AbortSignal) => requestJson<MiningPreflight>('/v1/factor-mining/preflight', { method: 'POST', signal, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) });
export const createMining = (payload: MiningRequest, signal: AbortSignal) => commandJson<{ run: MiningRun }>('/v1/factor-mining/runs', payload, signal);
export const cancelMining = (id: string, signal: AbortSignal) => commandJson<{ run: MiningRun }>(`/v1/factor-mining/runs/${encodeURIComponent(id)}/cancel`, {}, signal);
export const listMining = (offset: number, signal: AbortSignal) => requestJson<{ items: MiningSummary[]; total: number }>('/v1/factor-mining/runs?limit=20&offset=' + offset, { signal });
export const listResearchFactors = (offset: number, signal: AbortSignal) => requestJson<{ items: FactorSummary[]; total: number }>('/v1/factor-mining/factors?limit=20&offset=' + offset, { signal });
export const getFactorRevision = async (id: string, revision: number, signal: AbortSignal) => (await requestJson<{ factor: FactorDetail }>(`/v1/factor-mining/factors/${encodeURIComponent(id)}/revisions/${revision}`, { signal })).factor;
export const getFactorReferences = (id: string, revision: number, offset: number, signal: AbortSignal) => requestJson<FactorReferences>(`/v1/factor-mining/factors/${encodeURIComponent(id)}/revisions/${revision}/references?offset=${offset}&limit=20`, { signal });
export const publishRevision = (factor: FactorDetail, signal: AbortSignal) => commandJson('/v1/factor-mining/publications', { factor_id: factor.factor_id, revision: factor.revision, validation_report_id: factor.validation_id, channel: 'RESEARCH' }, signal);
export const revokeRevision = (factor: FactorDetail, reason: string, signal: AbortSignal) => commandJson(`/v1/factor-mining/factors/${factor.factor_id}/revisions/${factor.revision}/revoke`, { reason }, signal);
export const getMiningBundle = async (id: string, offset: number, after: number, signal: AbortSignal) => {
  const path = '/v1/factor-mining/runs/' + encodeURIComponent(id);
  const [run, trials, events] = await Promise.all([
    requestJson<{ run: MiningRun }>(path, { signal }),
    requestJson<{ items: TrialSummary[]; total: number }>(`${path}/trials?offset=${offset}&limit=20`, { signal }),
    requestJson<{ events: Array<{ sequence: number; type: string; payload: unknown; at: string }> }>(`${path}/events?after=${after}&limit=200`, { signal }),
  ]);
  return { run: run.run, trials, events: events.events };
};
export const getTrial = async (id: string, sequence: number, series: boolean, signal: AbortSignal) => (await requestJson<{ trial: TrialDetail }>(`/v1/factor-mining/runs/${encodeURIComponent(id)}/trials/${sequence}?include_series=${series}`, { signal })).trial;
