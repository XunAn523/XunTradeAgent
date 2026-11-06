import { useEffect, useMemo } from 'react';

/** Cancels superseded requests; identity guards also cover non-abortable work. */
class RequestScope {
  private active = true;
  private requests = new Map<string, { controller: AbortController; signal: AbortSignal; done: boolean }>();

  activate() { this.active = true; }
  cancel(channel: string) {
    this.requests.get(channel)?.controller.abort();
    this.requests.delete(channel);
  }
  dispose() {
    this.active = false;
    for (const channel of this.requests.keys()) this.cancel(channel);
  }
  pending(channel: string) {
    const request = this.requests.get(channel);
    return Boolean(this.active && request && !request.done && !request.signal.aborted);
  }
  begin(channel: string, parent?: AbortSignal) {
    this.cancel(channel);
    const controller = new AbortController();
    const request = { controller, signal: parent ? AbortSignal.any([controller.signal, parent]) : controller.signal, done: false };
    if (!this.active) controller.abort();
    this.requests.set(channel, request);
    return {
      signal: request.signal,
      current: () => this.active && this.requests.get(channel) === request && !request.signal.aborted,
      finish: () => { request.done = true; return this.active && this.requests.get(channel) === request; },
    };
  }
}

export function useRequestScope() {
  const scope = useMemo(() => new RequestScope(), []);
  useEffect(() => { scope.activate(); return () => scope.dispose(); }, [scope]);
  return scope;
}
