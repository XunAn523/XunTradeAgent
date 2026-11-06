import { useEffect, useRef } from 'react';

/** At most one awaited cycle; visibility and repeated focus never add timers. */
export function useSerialPolling(key: string | null, work: (signal: AbortSignal) => Promise<boolean | void>, delay: () => number) {
  const callbacks = useRef({ work, delay });
  callbacks.current = { work, delay };
  useEffect(() => {
    if (key === null) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let controller: AbortController | undefined;
    let running = false;
    let disposed = false;
    let wakeRequested = false;
    let failures = 0;
    const clear = () => { if (timer !== undefined) clearTimeout(timer); timer = undefined; };
    const schedule = () => {
      clear();
      if (!disposed && !document.hidden) timer = setTimeout(() => void run(),
        Math.max(callbacks.current.delay(), Math.min(60000, failures ? 1000 * 2 ** failures : 0)));
    };
    const run = async () => {
      if (disposed || document.hidden) return;
      if (running) { wakeRequested ||= Boolean(controller?.signal.aborted); return; }
      clear();
      running = true;
      controller = new AbortController();
      try {
        const result = await callbacks.current.work(controller.signal);
        if (!controller.signal.aborted) failures = result === false ? failures + 1 : 0;
      } catch {
        if (!controller.signal.aborted) failures += 1;
      } finally {
        running = false;
        if (wakeRequested && !disposed && !document.hidden) { wakeRequested = false; void run(); }
        else schedule();
      }
    };
    const wake = () => {
      if (document.hidden) { clear(); controller?.abort(); }
      else void run();
    };
    document.addEventListener('visibilitychange', wake);
    window.addEventListener('focus', wake);
    schedule();
    return () => {
      disposed = true; clear(); controller?.abort();
      document.removeEventListener('visibilitychange', wake);
      window.removeEventListener('focus', wake);
    };
  }, [key]);
}
