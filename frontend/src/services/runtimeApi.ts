import { commandJson, requestJson } from './http';

export type RuntimeStatus = {
  status: string; mode: string; checked_at: string;
  dependencies: Array<{ dependency: string; required: boolean; state: string; latency_ms: number | null; error_class: string | null;
    job?: { job_id: string; job_name: string; state: string; checkpoints_completed: number; last_checkpoint_at: string; checkpoint_age_seconds: number } | null }>;
  workers: Array<{ component: string; required: boolean; state: string; age_seconds: number | null; error_class: string | null }>;
  queues: Record<'outbox' | 'consumption' | 'replays' | 'strategies', Record<string, number | string | null> | null>;
  streams: Array<{ component: string; topic: string; state: string; lag_records: number | null; partitions: Array<{ partition: number; state: string; beginning_offset: number; end_offset: number; committed_offset: number | null; lag_records: number | null }> }> | null;
};
export type Delivery = { delivery_id: string; state: string; reason: string; failure_reason: string | null; first_seen_at: string;
  kafka_partition: number; kafka_offset: number; raw_truncated: boolean; reference: Record<string, unknown> | null;
  replay_id: string | null; replay_state: string | null };
export type ConsumerReplay = { replay_id: string; state: string; attempt_count: number; max_attempts: number; error_class: string | null; reason: string };
export const getRuntime = (_key: string, signal: AbortSignal) => requestJson<RuntimeStatus>('/v1/runtime/status', { signal });
export const getDeliveries = (offset: string, signal: AbortSignal) => requestJson<{ deliveries: Delivery[] }>(`/v1/runtime/consumer-deliveries?limit=20&offset=${offset}`, { signal });
export const createConsumerReplay = (id: string, reason: string, signal: AbortSignal) => commandJson<{ replay: ConsumerReplay }>(`/v1/runtime/consumer-deliveries/${encodeURIComponent(id)}/replays`, { reason }, signal);
export const getConsumerReplay = async (id: string, signal: AbortSignal) => (await requestJson<{ replay: ConsumerReplay }>(`/v1/runtime/consumer-replays/${encodeURIComponent(id)}`, { signal })).replay;
export const replayEnded = (value: ConsumerReplay) => ['SUCCEEDED', 'QUARANTINED', 'FAILED'].includes(value.state);
