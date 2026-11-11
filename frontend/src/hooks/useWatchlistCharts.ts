import { useCallback, useEffect, useRef, useState } from 'react';
import { getMarketBars, isMarketCollectionPending, type CanonicalTimeframe, type MarketBarsResult, type MarketProvider, type WatchlistItem } from '../services/marketApi';
import { getRealtimePollingState, IDLE_MARKET_POLL_INTERVAL_MS } from '../features/market-canvas/tradingSession';
import { useRequestScope } from './useRequestScope';
import { useSerialPolling } from './useSerialPolling';
import { requestDelay } from './requestDelay';

export type DetailChartState = { result: MarketBarsResult | null; loading: boolean; error: string | null };
const empty = (): DetailChartState => ({ result: null, loading: false, error: null });
type Frame = '1m' | '1d';

export function useWatchlistCharts(item: WatchlistItem | null, provider: MarketProvider | null, frame: Frame = '1d') {
  const instrument = item?.instrument_id;
  const source = item?.provider_id;
  const key = item ? `${source}:${instrument}` : null;
  const selected = useRef(key); selected.current = key;
  const requests = useRequestScope();
  const [view, setView] = useState({ key, '1m': empty(), '1d': empty() });
  const load = useCallback(async (frame: Frame, refresh = false, parent?: AbortSignal) => {
    if (!key || !instrument || !source || !provider || selected.current !== key) return;
    const request = requests.begin(frame, parent);
    const current = () => request.current() && selected.current === key;
    const update = (state: DetailChartState) => {
      if (current()) setView((previous) => current() ? {
        ...(previous.key === key ? previous : { key, '1m': empty(), '1d': empty() }), [frame]: state,
      } : previous);
    };
    try {
      if (![...provider.native_timeframes, ...provider.derived_timeframes].includes(frame as CanonicalTimeframe)) {
        update({ result: null, loading: false, error: frame === '1m' ? '当前数据源未提供 1m K 线。' : '当前数据源未提供日 K 线。' });
        return;
      }
      if (!refresh) update({ result: null, loading: true, error: null });
      for (let attempt = 0; attempt < (refresh ? 1 : 24); attempt += 1) {
        const result = await getMarketBars(source, instrument, frame, {
          limit: 360, cachePolicy: refresh ? 'REFRESH' : 'CACHE_FIRST', signal: request.signal,
        });
        if (!current()) return;
        if (!isMarketCollectionPending(result)) { update({ result, loading: false, error: null }); return; }
        if (refresh) return;
        update({ result: null, loading: true, error: `${result.message} 正在自动重试（${attempt + 1}/24）。` });
        if (attempt < 23) await requestDelay(Math.min(4000, Math.max(500, result.retry_after_ms)), request.signal);
      }
      update({ result: null, loading: false, error: 'K 线采集超时；保留当前自选标的，可稍后重新选择或切换数据源。' });
    } catch (error) {
      if (current() && !refresh) update({ result: null, loading: false, error: error instanceof Error ? error.message : '读取 K 线失败。' });
      return false;
    } finally { request.finish(); }
  }, [key, instrument, source, provider, requests]);
  useEffect(() => {
    setView({ key, '1m': { ...empty(), loading: Boolean(key) }, '1d': { ...empty(), loading: Boolean(key) } });
    void load(frame);
    return () => { requests.cancel('1m'); requests.cancel('1d'); };
  }, [key, frame, load, requests]);
  const polling = () => item ? getRealtimePollingState({ providerId: item.provider_id, assetClass: item.asset_class, venueId: item.venue_id }) : null;
  useSerialPolling(frame === '1m' ? key : null, async (signal) => {
    if (provider?.native_timeframes.includes('1m') && polling()?.isTradingSession && !requests.pending('1m')) return load('1m', true, signal);
  }, () => polling()?.pollIntervalMs ?? IDLE_MARKET_POLL_INTERVAL_MS);
  const unavailable = { ...empty(), loading: Boolean(key) };
  return { minuteChart: view.key === key ? view['1m'] : unavailable, dailyChart: view.key === key ? view['1d'] : unavailable };
}
