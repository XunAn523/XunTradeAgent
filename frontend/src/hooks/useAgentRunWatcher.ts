import { useCallback, useRef, useState } from 'react';
import { AgentApiError, getAgentRun, streamAgentRunEvents, type AgentRun, type AgentRunEvent } from '../services/agentApi';
import { requestDelay } from './requestDelay';
import { useRequestScope } from './useRequestScope';

export const terminalRunStates = new Set(['completed', 'failed', 'cancelled']);
const runStates = new Set(['created', 'queued', 'loading_snapshot', 'diagnosing', 'deciding', ...terminalRunStates]);
const encoder = new TextEncoder();
const message = (error: unknown) => error instanceof Error ? error.message : '无法读取 Agent 进度。';
const canonical = (value: unknown): string => JSON.stringify(value, (_key, item: unknown) => (
  item && typeof item === 'object' && !Array.isArray(item)
    ? Object.fromEntries(Object.entries(item).sort(([a], [b]) => a.localeCompare(b))) : item
));
const permanent = (error: unknown) => error instanceof AgentApiError && (
  [400, 401, 403, 404, 410].includes(error.status)
  || ['AGENT_RUN_REFERENCE_INVALID', 'AGENT_EVENT_STREAM_INVALID', 'AGENT_EVENT_STREAM_CLOSED'].includes(error.code ?? '')
);

/** JSON confirms state; SSE is a resumable, bounded view of the same run. */
export function useAgentRunWatcher(callbacks: {
  onRun: (run: AgentRun) => void;
  onEvent: (event: AgentRunEvent) => void;
  onStopped: (error: string) => void;
}) {
  const scope = useRequestScope();
  const latest = useRef(callbacks);
  latest.current = callbacks;
  const [events, setEvents] = useState<AgentRunEvent[]>([]);
  const [truncated, setTruncated] = useState(false);
  const [streamWarning, setStreamWarning] = useState<string | null>(null);
  const history = useRef({ runId: '', sequence: 0, cursor: '', bytes: 0, entries: [] as Array<{ event: AgentRunEvent; text: string; bytes: number }> });

  const cancel = useCallback(() => {
    scope.cancel('follow');
    history.current = { runId: '', sequence: 0, cursor: '', bytes: 0, entries: [] };
    setEvents([]); setTruncated(false); setStreamWarning(null);
  }, [scope]);

  const watch = useCallback(async (initial: AgentRun) => {
    const request = scope.begin('follow');
    const lifetime = new AbortController();
    const signal = AbortSignal.any([request.signal, lifetime.signal]);
    const current = () => request.current() && !lifetime.signal.aborted;
    if (history.current.runId !== initial.run_id) {
      history.current = { runId: initial.run_id, sequence: 0, cursor: '', bytes: 0, entries: [] };
      setEvents([]); setTruncated(false);
    }
    setStreamWarning(null);
    let terminal = false;
    let pollController: AbortController | undefined;
    let streamController: AbortController | undefined;
    const visibility = () => {
      if (document.hidden) { pollController?.abort(); streamController?.abort(); }
    };
    document.addEventListener('visibilitychange', visibility);
    const visible = async () => {
      while (document.hidden && current()) await requestDelay(200, signal);
    };
    const acceptRun = (run: AgentRun) => {
      if (!run || run.run_id !== initial.run_id || run.workspace_id !== initial.workspace_id
        || run.mode !== initial.mode || run.snapshot?.snapshot_id !== initial.snapshot.snapshot_id
        || run.snapshot?.snapshot_hash !== initial.snapshot.snapshot_hash || !runStates.has(run.state)) {
        throw new AgentApiError('Agent 进度引用与当前运行或输入快照不匹配。', 0, 'AGENT_RUN_REFERENCE_INVALID');
      }
      terminal = terminalRunStates.has(run.state);
      if (current()) latest.current.onRun(run);
    };
    const stream = async () => {
      let failures = 0;
      while (current() && !terminal) {
        await visible();
        if (!current() || terminal) return;
        streamController = new AbortController();
        const connectionSignal = AbortSignal.any([signal, streamController.signal]);
        const before = history.current.sequence;
        let failure: unknown;
        try {
          await streamAgentRunEvents(initial.run_id, { signal: connectionSignal, afterEventId: history.current.cursor || undefined, onEvent: (event) => {
            if (!current()) return;
            const stored = history.current;
            const text = canonical(event);
            if (event.sequence <= stored.sequence) {
              const prior = stored.entries.find((item) => item.event.sequence === event.sequence || item.event.event_id === event.event_id);
              if (prior && prior.text !== text) throw new AgentApiError('Agent 重放事件内容冲突。', 0, 'AGENT_EVENT_STREAM_INVALID');
              return;
            }
            if (event.sequence !== stored.sequence + 1 || stored.entries.some((item) => item.event.event_id === event.event_id)) {
              throw new AgentApiError('Agent 事件序列不连续。', 0, 'AGENT_EVENT_STREAM_INVALID');
            }
            const bytes = encoder.encode(text).byteLength;
            stored.entries.push({ event, text, bytes }); stored.bytes += bytes;
            stored.sequence = event.sequence; stored.cursor = event.event_id;
            while (stored.entries.length > 1000 || stored.bytes > 4 * 1024 * 1024) {
              stored.bytes -= stored.entries.shift()!.bytes; setTruncated(true);
            }
            setEvents(stored.entries.map((item) => item.event));
            if (!terminal) latest.current.onEvent(event);
          } });
        } catch (error) { failure = error; }
        if (!current() || terminal) return;
        if (connectionSignal.aborted) continue;
        failures = history.current.sequence > before ? 0 : failures + 1;
        if (permanent(failure) || failures >= 5) {
          setStreamWarning(`事件流已暂停：${failure ? message(failure) : '连续连接没有新事件。'} 运行状态仍由后端读取确认。`);
          return;
        }
        await requestDelay(Math.min(8000, 500 * 2 ** failures), signal);
      }
    };
    let streamTask: Promise<void> | undefined;
    try {
      acceptRun(initial);
      if (terminal) return;
      // Catch locally so a cancelled follower never leaves a rejected task behind.
      streamTask = stream().catch((error) => { if (current()) setStreamWarning(message(error)); });
      let failures = 0;
      while (current() && !terminal) {
        await visible();
        if (!current()) return;
        pollController = new AbortController();
        const pollSignal = AbortSignal.any([signal, pollController.signal]);
        try {
          const response = await getAgentRun(initial.run_id, pollSignal);
          if (!current() || pollSignal.aborted) continue;
          acceptRun(response.run); failures = 0;
        } catch (error) {
          if (!current()) return;
          if (pollSignal.aborted) continue;
          if (permanent(error) || ++failures >= 5) { latest.current.onStopped(message(error)); return; }
        }
        if (terminal) {
          // A server/proxy may keep sending heartbeats after completion.
          await Promise.race([streamTask, requestDelay(250, signal)]);
          return;
        }
        await requestDelay(Math.min(8000, 650 * 2 ** failures), signal);
      }
    } catch (error) { if (current()) latest.current.onStopped(message(error)); }
    finally {
      lifetime.abort(); pollController?.abort(); streamController?.abort();
      document.removeEventListener('visibilitychange', visibility);
      request.finish();
    }
  }, [scope]);
  return { watch, cancel, events, truncated, streamWarning };
}
