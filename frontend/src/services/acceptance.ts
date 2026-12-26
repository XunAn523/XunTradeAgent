import { useEffect, useState } from 'react';
import { ApiError, requestJson } from './http';

const path = '/v1/quant-workflows/acceptance';
export const isPreview = document.querySelector('meta[name="xun-acceptance-preview"][content="1"]') !== null;
export const flowNames = ['A', 'PA'] as const;
export const status = { PASS: '已通过', FAIL: '未通过', WAIT: '待验收', ERROR: '核验异常', STOPPED: '已停止', UNAVAILABLE: '证据不可用' };
export type FlowName = typeof flowNames[number];
type Count = number | null;
type Text = string | null;
export interface Evidence {
  flow: FlowName;
  state: keyof typeof status;
  observer: 'RUNNING' | 'OFFLINE' | 'FINISHED' | 'UNKNOWN' | 'OVERDUE';
  progress?: 'WAITING_CLOSE' | 'ADVANCING' | 'OVERDUE' | 'REVIEW' | 'FINISHED' | 'UNKNOWN';
  database?: 'UNKNOWN' | 'EVIDENCE_ONLY' | 'REACHABLE' | 'UNREACHABLE';
  timeline?: { date: string; state: 'CLOSED' | 'PENDING' }[];
  alert?: 'MISSED_WINDOW' | 'OBSERVER_OFFLINE' | 'CHECK_OVERDUE' | 'DATE_EVIDENCE_INVALID' | 'REVIEW_REQUIRED' | null;
  reason: string;
  run_id: Text;
  workflow_state: Text;
  observed: Count;
  required: Count;
  checked_at: Text;
  next_close: Text;
  stop_before: Text;
  gates: {name: string; state: 'PASS' | 'WAIT' | 'FAIL'; reason: string}[];
  orders: Count;
  fills: Count;
  pending: Count;
  protections: Count;
  quantity: Text;
  reconciliations: Count;
  calls: Count;
  fee_upper_cny: Text;
  new_model_calls: Count;
}
export interface Snapshot {
  checked_at: string;
  read_only: true;
  calendar: {
    state: 'OK' | 'RENEW_SOON' | 'INSUFFICIENT' | 'EXPIRED' | 'UNKNOWN';
    version: Text; remaining: Count; required: number; expires: Text; holdout_end: Text;
  };
  flows: Evidence[];
}

async function readSnapshot(signal: AbortSignal) {
  const init: RequestInit = { signal, cache: 'no-store' };
  let data: Snapshot;
  if (isPreview) {
    const response = await fetch(path, { ...init, mode: 'same-origin', signal: AbortSignal.any([signal, AbortSignal.timeout(15000)]) });
    if (!response.ok) throw new ApiError('验收状态不可用', response.status);
    data = await response.json();
  } else data = await requestJson<Snapshot>(path, init);
  if (data?.read_only !== true || !data.calendar || !Array.isArray(data.flows)
    || !data.flows.every(f => flowNames.includes(f.flow) && Array.isArray(f.gates))) throw new Error('Invalid response');
  return data;
}

export function useAcceptance() {
  const [snapshot, setSnapshot] = useState<Snapshot>();
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  const [busy, setBusy] = useState(true);
  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    const timer = window.setTimeout(async () => {
      try {
        const result = await readSnapshot(signal);
        if (!signal.aborted) setSnapshot(result);
      } catch (e) {
        if (signal.aborted) return;
        setSnapshot(undefined);
        setError(e instanceof ApiError && [401, 403].includes(e.status)
          ? '访问受限，请在本机打开验收中心。' : '暂时无法读取验收记录，请检查服务后重试。');
      } finally { if (!signal.aborted) setBusy(false); }
    }, 0);
    return () => { clearTimeout(timer); controller.abort(); };
  }, [revision]);
  return { snapshot, error, busy, refresh() { setBusy(true); setError(''); setRevision(n => n + 1); } };
}
