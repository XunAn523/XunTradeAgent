import { useCallback, useEffect, useRef } from 'react';

/** Latest pointer work and accumulated wheel work share one animation frame. */
export function useFrameActions() {
  const pending = useRef(new Map<string, () => void>());
  const frame = useRef<number | null>(null);
  const cancel = useCallback(() => {
    if (frame.current !== null) cancelAnimationFrame(frame.current);
    frame.current = null;pending.current.clear();
  }, []);
  const flush = useCallback(() => {
    if (frame.current !== null) cancelAnimationFrame(frame.current);
    frame.current = null;
    const actions = [...pending.current.values()];pending.current.clear();
    for (const action of actions) action();
  }, []);
  const schedule = useCallback((key: string, action: () => void) => {
    pending.current.set(key, action);
    if (frame.current === null) frame.current = requestAnimationFrame(flush);
  }, [flush]);
  useEffect(() => cancel, [cancel]);
  return { schedule, flush, cancel };
}
