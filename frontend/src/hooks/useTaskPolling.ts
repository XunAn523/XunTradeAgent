import { useEffect, useRef, useState } from 'react';
import { ApiError } from '../services/http';

/** One request at a time; a different task or an unmount invalidates every response. */
export function useTaskPolling<T>(key: string | null, load: (key: string, signal: AbortSignal) => Promise<T>, terminal: (value: T) => boolean, intervalMs = 1000) {
  const callbacks = useRef({ load, terminal });
  callbacks.current = { load, terminal };
  const [value, setValue] = useState<T | null>(null);
  const [loadedKey, setLoadedKey] = useState<string | null>(null);
  const [error, setError] = useState('');
  const [retry, setRetry] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let failures = 0;
    setValue(null);
    setLoadedKey(key);
    setError('');
    const poll = async () => {
      if (!key || controller.signal.aborted) return;
      if (document.hidden) { timer = setTimeout(() => void poll(), 4000); return; }
      let ended = false;
      try {
        const next = await callbacks.current.load(key, controller.signal);
        if (controller.signal.aborted) return;
        setValue(next);
        setError('');
        failures = 0;
        ended = callbacks.current.terminal(next);
      } catch (failure) {
        if (controller.signal.aborted) return;
        setError(failure instanceof Error ? failure.message : '读取任务失败');
        failures += 1;
        if (failure instanceof ApiError && failure.status >= 400 && failure.status < 500 && ![408, 429].includes(failure.status)) ended = true;
      }
      if (!ended && !controller.signal.aborted) timer = setTimeout(() => void poll(), Math.min(Math.max(8000, intervalMs), intervalMs * 2 ** failures));
    };
    void poll();
    return () => { controller.abort(); if (timer !== undefined) clearTimeout(timer); };
  }, [key, retry, intervalMs]);
  return { value: loadedKey === key ? value : null, error: loadedKey === key ? error : '', refresh: () => setRetry((current) => current + 1) };
}
