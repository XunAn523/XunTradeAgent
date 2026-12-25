import { useEffect, type Dispatch, type SetStateAction } from 'react';
import { listWatchlistItems, type WatchlistItem } from '../services/marketApi';
import { requestDelay } from './requestDelay';

// The initial GET schedules asynchronous collection. Even outside the session,
// read back its result without scheduling further crawler jobs.
export function useWatchlistWarmup(items: WatchlistItem[], update: Dispatch<SetStateAction<WatchlistItem[]>>) {
  const missing = items.filter(item => item.quote?.last == null)
    .map(item => item.provider_id + ':' + item.instrument_id).join('|');
  useEffect(() => {
    if (!missing) return;
    const request = new AbortController();
    void (async () => {
      for (const delay of [1200, 2400, 4500, 7000]) {
        await requestDelay(delay, request.signal);
        const result = await listWatchlistItems(request.signal, true);
        if (request.signal.aborted) return;
        const latest = new Map(result.items.map(item => [item.provider_id + ':' + item.instrument_id, item.quote]));
        update(previous => previous.map(item => {
          const quote = latest.get(item.provider_id + ':' + item.instrument_id);
          return item.quote?.last == null && quote?.last != null ? { ...item, quote } : item;
        }));
      }
    })().catch(() => { /* Keep the watchlist usable if the cache is unavailable. */ });
    return () => request.abort();
  }, [missing, update]);
}
