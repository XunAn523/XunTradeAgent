import { commandJson, requestJson } from './http';

export type ReviewFlow = 'A' | 'PA';
export type FlowStatus = {
  flow: ReviewFlow; enabled: boolean; run_id: string | null; state: string; stage: string;
  reason: string | null; next_step: string; updated_at: string | null;
};
export type WorkflowOverview = {
  environment: 'PAPER'; live_supported: false; flows: FlowStatus[];
  knowledge: { revision: string; ready: boolean; chunks: number };
};
export const getWorkflowOverview = (signal: AbortSignal) =>
  requestJson<WorkflowOverview>('/v1/quant-workflows/overview', { signal });
export const validWorkflowId = (id: string | null): id is string =>
  !!id && /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(id)
    && id !== '00000000-0000-0000-0000-000000000000';
export const workflowReviewUrl = (flow: ReviewFlow, runId: string) =>
  '/chat?' + new URLSearchParams({ flow, run_id: runId });

export const workflowStages = ['DATA_CHECK','RESEARCH_DESIGN','FACTOR_SEARCH','COMBINATION','ASSEMBLY_BACKTEST','ATTRIBUTION','INDEPENDENT_VALIDATION','PAPER_ADMISSION','PAPER_RUNNING','RECONCILIATION'] as const;
export type WorkflowRun = { run_id: string; state: string; stage: string; reason: string | null; generation: number; created_at: string; updated_at: string;
  request: { instrument_id: string; mode: string; snapshot_id?: string; data_requirement?: { provider_id: string } } };
type Paper = { binding_id: string; account_id: string; state: string; available_cash: number; reserved_cash: number; orders: number; fills: number; recorded_sessions: number; clock_evidence: string };
export type WorkflowEvidence = {
  observed_at: string;
  budget: { authorized_cny: number; committed_cny: number; reserved_cny: number; activities: number; max_runs: number; base_max_runs?: number; pa_additional_activities?: number; model_calls: number; max_model_requests: number; backtests: number; max_backtests: number } | null;
  model_calls: Array<{ call_id: string; state: string; origin: string; model: string; cost_upper_cny: number | null; usage: Record<string, number> }>;
  reports: Array<{ result_id: string; generation: number; kind: string; result_hash: string; projection_state: string; summary: Record<string, unknown> }>;
  range_delivery: { state: string; reason: string | null; projection_state: string | null; manifest_hash: string | null } | null;
  paper: Paper | null; version: { active_run_id: string; revision: number } | null;
  successors: Array<{ parent_run_id: string; child_run_id: string }>;
  future_input: { snapshot_id: string | null; manifest_hash: string | null; spec_hash: string } | null;
};
export type WorkflowDetail = { run: WorkflowRun; steps: Array<{ step_id: string; generation: number; stage: string; state: string }>;
  study_design: { scope: string; plan: Record<string, unknown> } | null;
  data_requirement: { state: string; reason: string | null; delivery_hash: string | null } | null;
  combination_set: { body: Record<string, unknown> } | null;
  bundle_qualification: { passed: boolean; valid_to: string } | null;
};
export type WorkflowView = WorkflowDetail & { evidence: WorkflowEvidence };
export const getWorkflowCapabilities = (_key: string, signal: AbortSignal) => requestJson<{ enabled: boolean }>('/v1/quant-workflows/capabilities', { signal });
export const listWorkflows = (_key: string, signal: AbortSignal) => requestJson<{ items: WorkflowRun[] }>('/v1/quant-workflows?limit=20', { signal });
export async function getWorkflow(id: string, signal: AbortSignal): Promise<WorkflowView> {
  const path = `/v1/quant-workflows/${encodeURIComponent(id)}`;
  const [detail, receipt] = await Promise.all([requestJson<WorkflowDetail>(path, { signal }), requestJson<{ evidence: WorkflowEvidence }>(`${path}/evidence`, { signal })]);
  return { ...detail, ...receipt };
}
export const createWorkflow = (instrument: string, signal: AbortSignal) => commandJson<{ run: WorkflowRun }>('/v1/quant-workflows', {
  instrument_id: `EQUITY:CN.SSE:${instrument}`, mode: 'synthetic_paper', timeframe: '1d',
  data_requirement: { provider_id: 'parquet_replay', min_bars: 300, max_bars: 300 },
}, signal);
export const controlWorkflow = (id: string, action: string, signal: AbortSignal) => commandJson(`/v1/quant-workflows/${encodeURIComponent(id)}/${action}`, {}, signal);
