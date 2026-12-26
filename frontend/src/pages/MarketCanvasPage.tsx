import { CandlestickChart, Check, Database, RefreshCw, Search, Star } from 'lucide-react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  type AssetClass,
  type CanonicalMarketBar,
  type CanonicalTimeframe,
  type CatalogInstrument,
  type WatchlistItem,
  addWatchlistItem,
  getMarketBars,
  isMarketCollectionPending,
  listMarketProviders,
  listWatchlistItems,
  type MarketBarsResult,
  MarketApiError,
  type MarketProvider,
  removeWatchlistItem,
  searchMarketInstruments,
} from '../services/marketApi';
import { requestJson } from '../services/http';
import { barRoute, defaultCnProvider, temporaryFailure, type HealthRow } from '../features/market-canvas/cnBarRouting';
import { useSearchParams } from 'react-router-dom';
import InteractiveCandlestickChart from '../components/charts/InteractiveCandlestickChart';
import MarketDepthTapePanel from '../components/market/MarketDepthTapePanel';
import { useMarketDetails } from '../hooks/useMarketDetails';
import { useRequestScope } from '../hooks/useRequestScope';
import { useSerialPolling } from '../hooks/useSerialPolling';
import { useWatchlistWarmup } from '../hooks/useWatchlistWarmup';
import { requestDelay } from '../hooks/requestDelay';
import { formatInstrumentSymbol } from '../features/market-canvas/instrumentDisplay';
import {
  getRealtimePollingState,
  IDLE_MARKET_POLL_INTERVAL_MS,
  LIVE_MARKET_POLL_INTERVAL_MS,
} from '../features/market-canvas/tradingSession';

const timeframeOrder: CanonicalTimeframe[] = ['1m', '5m', '15m', '30m', '1h', '4h', '1d', '1month'];
const marketFilters = ['全部', 'A 股', '期货', '美股', '外汇'] as const;
type MarketFilter = typeof marketFilters[number];
const assetClassByFilter: Record<MarketFilter, AssetClass | undefined> = {
  '全部': undefined,
  'A 股': 'EQUITY',
  '期货': 'FUTURE',
  '美股': 'EQUITY',
  '外汇': 'FX_SPOT',
};

type ChartBar = [number, number, number, number];

function displayProvider(provider: MarketProvider) {
  if (provider.provider_id === 'tencent_cn_public') return '腾讯财经 · A 股公开行情';
  if (provider.provider_id === 'eastmoney_public') return '东方财富 · A 股公开行情';
  if (provider.provider_id === 'tencent_us_public') return '腾讯财经 · 美股公开行情';
  if (provider.provider_id === 'sina_public') return '新浪财经 · 外汇 / 国内期货公开行情';
  return provider.provider_id;
}

function marketForInstrument(instrument: CatalogInstrument): Exclude<MarketFilter, '全部'> {
  if (instrument.asset_class === 'FUTURE') return '期货';
  if (instrument.asset_class === 'FX_SPOT') return '外汇';
  return instrument.venue_id.startsWith('US.') ? '美股' : 'A 股';
}

function defaultMarketFilter(provider: MarketProvider): MarketFilter {
  if (['eastmoney_public', 'tencent_cn_public'].includes(provider.provider_id)) return 'A 股';
  if (provider.provider_id === 'tencent_us_public') return '美股';
  if (provider.asset_classes.includes('FUTURE')) return '期货';
  if (provider.asset_classes.length === 1 && provider.asset_classes[0] === 'FX_SPOT') return '外汇';
  return '全部';
}

function providerSupportsMarket(provider: MarketProvider, market: MarketFilter) {
  if (market === '全部') return true;
  if (market === 'A 股') return ['eastmoney_public', 'tencent_cn_public'].includes(provider.provider_id);
  if (market === '美股') return provider.provider_id === 'tencent_us_public';
  if (market === '期货') return provider.asset_classes.includes('FUTURE');
  return provider.asset_classes.includes('FX_SPOT');
}

async function readHealth(signal: AbortSignal): Promise<HealthRow[]> {
  try {
    const result = await requestJson<{ sources?: HealthRow[] }>('/v1/runtime/collection-health',
      { signal: AbortSignal.any([signal, AbortSignal.timeout(2000)]) });
    return Array.isArray(result.sources) ? result.sources : [];
  } catch { return []; } // Optional telemetry must not prevent access to the original default.
}

function preferredProviderForMarket(providers: MarketProvider[], market: MarketFilter, health: HealthRow[]) {
  if (market === 'A 股') return defaultCnProvider(providers, health) ?? null;
  const compatible = providers.filter((provider) => providerSupportsMarket(provider, market));
  const preferredId = market === '美股'
      ? 'tencent_us_public'
      : market === '期货' || market === '外汇'
        ? 'sina_public'
        : undefined;
  return compatible.find((provider) => provider.provider_id === preferredId) ?? compatible[0] ?? null;
}

function searchPlaceholder(provider: MarketProvider | null, market: MarketFilter): string {
  if (provider?.provider_id === 'tencent_us_public' || market === '美股') return '输入美股代码，例如 AAPL / NVDA / TSLA';
  if (provider?.provider_id === 'sina_public' && market === '全部') return '输入货币对或连续合约，例如 USDJPY / RB0';
  if (market === '外汇') return '输入货币对，例如 USDJPY / EURUSD / USDCNY';
  if (market === '期货') return '输入连续合约，例如 RB0 / AU0 / IF0';
  return '输入 A 股代码或名称，例如 600519.SH / 贵州茅台';
}

function assetClassForFilter(filter: MarketFilter): AssetClass | undefined {
  return assetClassByFilter[filter];
}

function formatPrice(value: number, precision: number) {
  return value.toLocaleString('en-US', { minimumFractionDigits: precision, maximumFractionDigits: precision });
}

function formatWatchlistPrice(item: WatchlistItem) {
  const value = item.quote?.last ?? null;
  if (value == null || value === '') return '—';
  const numeric = Number(value);
  if (!Number.isFinite(numeric)) return '—';
  const precision = item.asset_class === 'FX_SPOT'
    ? (item.quote_currency === 'JPY' ? 3 : 5)
    : 2;
  return numeric.toLocaleString('zh-CN', { minimumFractionDigits: precision, maximumFractionDigits: precision });
}

function precisionFor(bars: CanonicalMarketBar[]) {
  return Math.min(8, Math.max(2, ...bars.map((bar) => (bar.close.split('.')[1]?.length ?? 0))));
}

function apiErrorMessage(error: unknown) {
  if (error instanceof MarketApiError) {
    return error.code ? `${error.code}：${error.message}` : error.message;
  }
  return '市场数据请求失败，请稍后重试。';
}

export default function MarketCanvasPage() {
  const [searchParams] = useSearchParams();
  const requestedInstrumentId = searchParams.get('instrument_id')?.trim() ?? '';
  const requestedProviderId = searchParams.get('provider_id')?.trim() ?? '';
  const requestedSymbol = searchParams.get('symbol')?.trim() ?? '';
  const autoOpenRequestRef = useRef<string | null>(null);
  const blurTimer = useRef<number | null>(null);
  const selectedInstrumentKeyRef = useRef<string | null>(null);
  const selectedBarsKeyRef = useRef<string | null>(null);
  const requests = useRequestScope();
  const [providers, setProviders] = useState<MarketProvider[]>([]);
  const [sourceId, setSourceId] = useState('');
  const health = useRef<HealthRow[]>([]);
  const fallback = useRef<{ key: string; id: string } | null>(null);
  const [pinned, setPinned] = useState(Boolean(requestedProviderId));
  const [routeNotice, setRouteNotice] = useState('');
  const [marketFilter, setMarketFilter] = useState<MarketFilter>('A 股');
  const [query, setQuery] = useState('');
  const [suggestions, setSuggestions] = useState<CatalogInstrument[]>([]);
  const [suggestionsOpen, setSuggestionsOpen] = useState(false);
  const [loadingSuggestions, setLoadingSuggestions] = useState(false);
  const [watchlistItems, setWatchlistItems] = useState<WatchlistItem[]>([]);
  useWatchlistWarmup(watchlistItems, setWatchlistItems);
  const [loadingWatchlist, setLoadingWatchlist] = useState(false);
  const [selected, setSelected] = useState<CatalogInstrument | null>(null);
  const [barsResult, setBarsResult] = useState<MarketBarsResult | null>(null);
  const [interval, setInterval] = useState<CanonicalTimeframe>('1d');
  const [searchMessage, setSearchMessage] = useState('正在读取已启用的数据来源…');
  const [loadingProviders, setLoadingProviders] = useState(true);
  const [loadingBars, setLoadingBars] = useState(false);
  const [loadingLiveBars, setLoadingLiveBars] = useState(false);
  const { orderBook, tradeTape, loadingOrderBook, loadingTradeTape, orderBookMessage, tradeTapeMessage,
    loadMarketDetails: readDetails, resetDetails } = useMarketDetails(selectedInstrumentKeyRef, apiErrorMessage);
  const loadMarketDetails = (provider: MarketProvider, item: CatalogInstrument, signal?: AbortSignal, skipBusy = false) =>
    readDetails(provider.provider_id === 'tencent_cn_public' && item.venue_id === 'CN.BSE'
      ? { ...provider, supported_data_kinds: provider.supported_data_kinds.filter(kind => kind !== 'TICK') }
      : provider, item, signal, skipBusy);
  const [marketRealtimeActive, setMarketRealtimeActive] = useState(false);
  const [watchlistRealtimeActive, setWatchlistRealtimeActive] = useState(false);

  const source = providers.find((provider) => provider.provider_id === sourceId) ?? null;
  const chartProvider = providers.find(p => p.provider_id === barsResult?.provider_id) ?? source;
  const instrumentAutocompleteEnabled = Boolean(source?.supports_instrument_search);
  const availableMarketFilters = useMemo<Exclude<MarketFilter, '全部'>[]>(() => marketFilters.filter(
    (filter): filter is Exclude<MarketFilter, '全部'> => filter !== '全部' && providers.some((provider) => providerSupportsMarket(provider, filter)),
  ), [providers]);
  const availableSources = useMemo(() => providers.filter((provider) => providerSupportsMarket(provider, marketFilter)), [marketFilter, providers]);
  const supportedTimeframes = useMemo(() => {
    if (!source) return [];
    const supported = new Set([...source.native_timeframes, ...source.derived_timeframes]);
    return timeframeOrder.filter((timeframe) => supported.has(timeframe));
  }, [source]);
  const chartBars = useMemo<ChartBar[]>(() => (barsResult?.bars ?? []).reduce<ChartBar[]>((result, bar) => {
    const numericBar: ChartBar = [Number(bar.open), Number(bar.high), Number(bar.low), Number(bar.close)];
    if (numericBar.every(Number.isFinite)) result.push(numericBar);
    return result;
  }, []), [barsResult]);
  const precision = useMemo(() => precisionFor(barsResult?.bars ?? []), [barsResult]);
  const latest = chartBars.at(-1)?.[3] ?? 0;
  const previous = chartBars.at(-2)?.[3] ?? latest;
  const change = previous === 0 ? 0 : (latest - previous) / previous * 100;
  const latestBar = barsResult?.bars.at(-1) ?? null;
  const hasReportedVolume = useMemo(
    () => (barsResult?.bars ?? []).some((bar) => bar.volume !== null),
    [barsResult],
  );
  const openSuggestions = () => {
    if (blurTimer.current !== null) window.clearTimeout(blurTimer.current);
    blurTimer.current = null; setSuggestionsOpen(true);
  };
  const closeSuggestions = () => {
    if (blurTimer.current !== null) window.clearTimeout(blurTimer.current);
    blurTimer.current = window.setTimeout(() => { blurTimer.current = null; setSuggestionsOpen(false); }, 120);
  };
  useEffect(() => () => { if (blurTimer.current !== null) window.clearTimeout(blurTimer.current); }, []);

  const loadBars = useCallback(async (
    providerId: string, instrument: CatalogInstrument, timeframe: CanonicalTimeframe,
    options: { live?: boolean; signal?: AbortSignal } = {},
  ) => {
    const instrumentKey = `${providerId}:${instrument.instrument_id}`;
    const targetKey = `${instrumentKey}:${timeframe}`;
    if (selectedInstrumentKeyRef.current !== instrumentKey || selectedBarsKeyRef.current !== targetKey) return;
    const request = requests.begin('bars', options.signal);
    const current = () => request.current() && selectedBarsKeyRef.current === targetKey && selectedInstrumentKeyRef.current === instrumentKey;
    setLoadingBars(!options.live); setLoadingLiveBars(Boolean(options.live));
    if (!options.live) setBarsResult(null);
    const automatic = !pinned && instrument.instrument_id.startsWith('EQUITY:CN.');
    const previous = fallback.current?.key === targetKey ? fallback.current.id : undefined;
    const route = barRoute(providers, health.current, timeframe, providerId, instrument.instrument_id, pinned, previous);
    const failed = (message: string) => {
      if (!current()) return;
      if (!options.live) setSearchMessage(message);
      if (automatic) setRouteNotice('K 线刷新失败，未切换到其他可用来源。' + message);
      else if (pinned && instrument.instrument_id.startsWith('EQUITY:CN.')) setRouteNotice('已固定数据源，未自动切换。' + message);
    };
    try {
      if (!route.length) { failed('暂无可用备用来源，请稍后重试或手动指定。'); return false; }
      for (const [index, id] of route.entries()) {
        if (index) await requestDelay(350, request.signal);
        if (!current()) return;
        const alternate = id !== providerId;
        const label = displayProvider(providers.find(p => p.provider_id === id)!);
        if (alternate) {
          fallback.current = { key: targetKey, id };
          setRouteNotice(`K 线备用来源为${label}，盘口与成交来源不变。`);
        }
        try {
          for (let attempt = 0; attempt < 24; attempt += 1) {
            const result = await getMarketBars(id, instrument.instrument_id, timeframe, {
              cachePolicy: attempt ? 'CACHE_ONLY' : options.live && !index ? 'REFRESH' : 'CACHE_FIRST', signal: request.signal,
            });
            if (!current()) return;
            if (!isMarketCollectionPending(result)) {
              if (!result.bars.length && automatic) break;
              if (automatic && (result.provider_id && result.provider_id !== id ||
                  result.bars.some(b => b.instrument_id !== instrument.instrument_id || b.timeframe !== timeframe || b.source.provider_id !== id))) {
                failed('返回的来源或标的不一致，已忽略。'); return false;
              }
              setBarsResult({ ...result, provider_id: result.provider_id ?? id });
              if (!alternate) setRouteNotice('');
              if (!result.bars.length && pinned && instrument.instrument_id.startsWith('EQUITY:CN.')) {
                setRouteNotice('已固定数据源，当前没有 K 线，未自动切换。');
              }
              if (!options.live) setSearchMessage(result.bars.length ? `已显示 ${result.bars.length} 根规范 K 线。` : '当前查询没有可展示的 K 线。');
              return;
            }
            if (!options.live) setSearchMessage(`${result.message} 正在等待采集（${attempt + 1}/24）。`);
            if (attempt < 23) await requestDelay(Math.min(4000, Math.max(result.retry_after_ms, 500)), request.signal);
          }
          if (!route[index + 1]) failed('当前来源尚无可展示的 K 线。');
        } catch (error) {
          if (!current()) return;
          if (!(error instanceof MarketApiError) || !temporaryFailure(error.status) || !route[index + 1]) {
            failed(apiErrorMessage(error)); return false;
          }
        }
      }
      return false;
    } catch (error) {
      if (current()) failed(apiErrorMessage(error));
      return false;
    } finally {
      if (request.finish() && selectedBarsKeyRef.current === targetKey) { setLoadingBars(false); setLoadingLiveBars(false); }
    }
  }, [requests, providers, pinned]);

  const openInstrument = async (instrument: CatalogInstrument) => {
    if (!source) return;
    requests.cancel('search'); requests.cancel('auto-search'); requests.cancel('suggestions');
    fallback.current = null; setRouteNotice('');
    const instrumentKey = `${source.provider_id}:${instrument.instrument_id}`;
    const providerTimeframes = new Set([...instrument.native_timeframes, ...instrument.derived_timeframes]);
    const nextTimeframe = providerTimeframes.has(interval) ? interval : instrument.native_timeframes.includes('1d') ? '1d' : instrument.native_timeframes[0];
    selectedInstrumentKeyRef.current = instrumentKey;
    selectedBarsKeyRef.current = `${instrumentKey}:${nextTimeframe}`;
    setSelected(instrument);
    setInterval(nextTimeframe);
    await Promise.all([
      loadBars(source.provider_id, instrument, nextTimeframe),
      loadMarketDetails(source, instrument),
    ]);
  };

  const reloadWatchlist = useCallback(async () => {
    const request = requests.begin('watchlist');
    setLoadingWatchlist(true);
    try {
      const result = await listWatchlistItems(request.signal);
      if (request.current()) setWatchlistItems(result.items);
    } catch {
      if (request.current()) setWatchlistItems([]);
    } finally {
      if (request.finish()) setLoadingWatchlist(false);
    }
  }, [requests]);

  const refreshWatchlistQuotes = useCallback(async (signal?: AbortSignal) => {
    const request = requests.begin('watchlist', signal);
    try {
      const result = await listWatchlistItems(request.signal);
      if (request.current()) setWatchlistItems(result.items);
    } catch {
      // Keep the last valid quote snapshot visible while a public Provider is transiently unavailable.
      return false;
    } finally { request.finish(); }
  }, [requests]);

  useEffect(() => {
    const request = requests.begin('providers');
    setLoadingProviders(true);
    void Promise.all([listMarketProviders(request.signal),
      requestedProviderId ? Promise.resolve([]) : readHealth(request.signal)]).then(([result, metrics]) => {
      if (!request.current()) return;
      const enabled = result.providers.filter((provider) => provider.status === 'ENABLED');
      setProviders(enabled);
      health.current = metrics;
      setPinned(Boolean(requestedProviderId));
      const requestedProvider = enabled.find((provider) => provider.provider_id === requestedProviderId);
      const initialMarket = requestedProvider ? defaultMarketFilter(requestedProvider) : 'A 股';
      const initial = requestedProviderId ? requestedProvider : preferredProviderForMarket(enabled, initialMarket, metrics);
      if (initial) {
        if (selectedInstrumentKeyRef.current && !selectedInstrumentKeyRef.current.startsWith(initial.provider_id + ':')) {
          clearSelection('数据来源已切换，正在准备当前来源的行情。');
        }
        setMarketFilter(initialMarket);
        setSourceId(initial.provider_id);
        setInterval(initial.native_timeframes.includes('1d') ? '1d' : initial.native_timeframes[0] ?? '1m');
        setSearchMessage('请先选择市场分区；系统会自动匹配默认数据源，也可在兼容数据源中切换。');
      } else {
        setSourceId('');
        clearSelection(requestedProviderId ? '指定来源不可用，未自动替换。请选择其他来源。' : '当前没有可自动选用的来源，可尝试手动选择。');
      }
    }).catch((error: unknown) => {
      if (request.current()) setSearchMessage(apiErrorMessage(error));
    }).finally(() => {
      if (request.current()) setLoadingProviders(false);
      request.finish();
    });
    return () => requests.cancel('providers');
  }, [requestedProviderId, requests]);

  useEffect(() => {
    void reloadWatchlist();
  }, [reloadWatchlist]);

  useSerialPolling(marketFilter === 'A 股' && !pinned && !loadingProviders ? 'cn-health' : null, async signal => {
    const metrics = await readHealth(signal);
    if (signal.aborted) return;
    health.current = metrics;
    if (!selectedInstrumentKeyRef.current && !query && !requests.pending('search') && !requests.pending('auto-search')) {
      const next = defaultCnProvider(providers, metrics, sourceId);
      if (next) setSourceId(next.provider_id);
    }
  }, () => 60_000);

  const marketPolling = () => source && selected ? getRealtimePollingState({
    providerId: source.provider_id, assetClass: selected.asset_class, venueId: selected.venue_id,
  }) : null;
  useEffect(() => { setMarketRealtimeActive(Boolean(marketPolling()?.isTradingSession)); }, [source, selected]);
  useSerialPolling(source && selected ? `${source.provider_id}:${selected.instrument_id}:${interval}` : null, async (signal) => {
    if (!source || !selected) return;
    setMarketRealtimeActive(Boolean(marketPolling()?.isTradingSession));
    const results = await Promise.all([
      requests.pending('bars') ? undefined : loadBars(source.provider_id, selected, interval, { live: true, signal }),
      loadMarketDetails(source, selected, signal, true),
    ]);
    return results.every((result) => result !== false);
  }, () => marketPolling()?.pollIntervalMs ?? IDLE_MARKET_POLL_INTERVAL_MS);
  const quotesOpen = () => watchlistItems.some((item) => getRealtimePollingState({
    providerId: item.provider_id, assetClass: item.asset_class, venueId: item.venue_id,
  }).isTradingSession);
  useEffect(() => { setWatchlistRealtimeActive(quotesOpen()); }, [watchlistItems]);
  useSerialPolling(loadingWatchlist ? null : 'market-watchlist', async (signal) => {
    const live = quotesOpen(); setWatchlistRealtimeActive(live);
    if (live && !requests.pending('watchlist') && !requests.pending('watchlist-mutation')) return refreshWatchlistQuotes(signal);
  }, () => quotesOpen() ? LIVE_MARKET_POLL_INTERVAL_MS : IDLE_MARKET_POLL_INTERVAL_MS);

  useEffect(() => {
    const keyword = query.trim();
    const awaitingUrlProvider = requestedProviderId && requestedInstrumentId
      && autoOpenRequestRef.current !== `${requestedProviderId}:${requestedInstrumentId}`
      && source?.provider_id !== requestedProviderId;
    if (!keyword || !source || !instrumentAutocompleteEnabled || awaitingUrlProvider) {
      requests.cancel('suggestions');
      setSuggestions([]);
      setLoadingSuggestions(false);
      return undefined;
    }
    const request = requests.begin('suggestions');
    const timer = window.setTimeout(() => {
      setLoadingSuggestions(true);
      void searchMarketInstruments(source.provider_id, keyword, assetClassForFilter(marketFilter), request.signal).then((result) => {
        if (!request.current()) return;
        setSuggestions(result.instruments.filter((instrument) => marketFilter === '全部' || marketForInstrument(instrument) === marketFilter));
      }).catch(() => {
        if (request.current()) setSuggestions([]);
      }).finally(() => {
        if (request.current()) setLoadingSuggestions(false);
        request.finish();
      });
    }, 220);
    return () => { requests.cancel('suggestions'); window.clearTimeout(timer); };
  }, [instrumentAutocompleteEnabled, marketFilter, query, source, requests, requestedProviderId, requestedInstrumentId]);

  useEffect(() => {
    const requestKey = requestedInstrumentId ? `${requestedProviderId}:${requestedInstrumentId}` : '';
    if (!requestKey) {
      autoOpenRequestRef.current = null;
      return;
    }
    if (!source || (requestedProviderId && source.provider_id !== requestedProviderId) || autoOpenRequestRef.current === requestKey) return;

    autoOpenRequestRef.current = requestKey;
    const request = requests.begin('auto-search');
    const candidates = [requestedInstrumentId, requestedSymbol].filter((candidate, index, values) => candidate && values.indexOf(candidate) === index);
    setQuery(requestedSymbol || requestedInstrumentId);
    setSuggestionsOpen(false);
    setSearchMessage('正在从自选资产加载对应标的行情…');

    void (async () => {
      try {
        let instrument: CatalogInstrument | undefined;
        for (const candidate of candidates) {
          const result = await searchMarketInstruments(source.provider_id, candidate, undefined, request.signal);
          if (!request.current()) return;
          instrument = result.instruments.find((item) => item.instrument_id === requestedInstrumentId) ?? result.instruments[0];
          if (instrument) break;
        }
        if (!request.current()) return;
        if (!instrument) {
          setSearchMessage(`当前数据来源未找到自选标的“${requestedSymbol || requestedInstrumentId}”。`);
          return;
        }
        const providerTimeframes = new Set([...instrument.native_timeframes, ...instrument.derived_timeframes]);
        const nextTimeframe = providerTimeframes.has('1d') ? '1d' : instrument.native_timeframes[0] ?? '1m';
        setMarketFilter(marketForInstrument(instrument));
        setQuery(instrument.symbol);
        await openInstrument(instrument);
      } catch (error) {
        if (request.current()) setSearchMessage(apiErrorMessage(error));
      } finally { request.finish(); }
    })();

    return () => requests.cancel('auto-search');
  }, [loadBars, requestedInstrumentId, requestedProviderId, requestedSymbol, source, requests]);

  const clearSelection = (message: string) => {
    requests.cancel('bars'); requests.cancel('search'); requests.cancel('auto-search'); requests.cancel('suggestions');
    fallback.current = null;
    setRouteNotice('');
    selectedInstrumentKeyRef.current = null;
    selectedBarsKeyRef.current = null;
    setSelected(null);
    setBarsResult(null);
    setLoadingBars(false);
    setLoadingLiveBars(false);
    resetDetails();
    setSuggestions([]);
    setSearchMessage(message);
  };

  const selectMarket = (market: Exclude<MarketFilter, '全部'>) => {
    const next = preferredProviderForMarket(providers, market, health.current);
    setPinned(false);
    setMarketFilter(market);
    setSuggestionsOpen(false);
    if (next) {
      setSourceId(next.provider_id);
      setInterval(next.native_timeframes.includes('1d') ? '1d' : next.native_timeframes[0] ?? '1m');
      clearSelection(`${market}分区已切换，已自动选择${displayProvider(next)}；可在数据源中手动切换。`);
      return;
    }
    setSourceId('');
    clearSelection(`${market}分区当前没有可用的数据源。`);
  };

  const selectSource = (providerId: string) => {
    if (providerId === 'auto') { selectMarket('A 股'); return; }
    const next = availableSources.find((provider) => provider.provider_id === providerId);
    if (!next) return;
    setPinned(true);
    setSourceId(next.provider_id);
    setInterval(next.native_timeframes.includes('1d') ? '1d' : next.native_timeframes[0] ?? '1m');
    setSuggestionsOpen(false);
    clearSelection(`数据源已切换为${displayProvider(next)}；请重新搜索标的。`);
  };

  const searchInstrument = async () => {
    if (!source) return;
    const keyword = query.trim();
    if (!keyword) {
      clearSelection('请输入标的代码、名称或 instrument_id。');
      return;
    }
    clearSelection('正在查询已审核的标的目录…');
    const request = requests.begin('search');
    try {
      const result = await searchMarketInstruments(source.provider_id, keyword, assetClassForFilter(marketFilter), request.signal);
      if (!request.current()) return;
      const instrument = result.instruments.find((item) => marketFilter === '全部' || marketForInstrument(item) === marketFilter);
      if (!instrument) {
        setSearchMessage(`当前来源与市场范围内未找到“${keyword}”。请检查代码、名称或数据来源。`);
        return;
      }
      setSuggestionsOpen(false);
      await openInstrument(instrument);
    } catch (error) {
      if (request.current()) setSearchMessage(apiErrorMessage(error));
    } finally { request.finish(); }
  };

  const toggleSelectedWatchlist = async () => {
    if (!selected || !source) return;
    const request = requests.begin('watchlist-mutation');
    try {
      const existing = watchlistItems.some((item) => item.instrument_id === selected.instrument_id);
      const result = existing
        ? await removeWatchlistItem(selected.instrument_id, request.signal)
        : await addWatchlistItem(selected.instrument_id, source.provider_id, request.signal);
      if (request.current()) { requests.cancel('watchlist'); setWatchlistItems(result.items); setLoadingWatchlist(false); }
    } catch (error) {
      if (request.current()) setSearchMessage(apiErrorMessage(error));
    } finally { request.finish(); }
  };

  const openWatchlistItem = async (item: WatchlistItem) => {
    requests.cancel('search'); requests.cancel('auto-search'); requests.cancel('suggestions');
    const cn = item.venue_id.startsWith('CN.') && item.asset_class === 'EQUITY';
    const fixed = cn && pinned && source && providerSupportsMarket(source, 'A 股');
    const provider = cn ? fixed ? source : defaultCnProvider(providers, health.current, sourceId)
      : providers.find((candidate) => candidate.provider_id === item.provider_id && candidate.status === 'ENABLED');
    if (!provider) {
      setSearchMessage(`自选标的“${item.symbol}”的数据来源当前不可用。`);
      return;
    }
    fallback.current = null; setRouteNotice('');
    setPinned(Boolean(fixed));
    const instrument: CatalogInstrument = {
      instrument_id: item.instrument_id,
      asset_class: item.asset_class,
      venue_id: item.venue_id,
      symbol: item.symbol,
      display_name: item.display_name,
      quote_currency: item.quote_currency,
      volume_unit: item.volume_unit,
      native_timeframes: provider.native_timeframes,
      derived_timeframes: provider.derived_timeframes,
    };
    const providerTimeframes = new Set([...instrument.native_timeframes, ...instrument.derived_timeframes]);
    const nextTimeframe = providerTimeframes.has('1d') ? '1d' : instrument.native_timeframes[0] ?? '1m';
    setSourceId(provider.provider_id);
    setMarketFilter(marketForInstrument(instrument));
    setQuery(item.symbol);
    setSuggestionsOpen(false);
    selectedInstrumentKeyRef.current = `${provider.provider_id}:${instrument.instrument_id}`;
    selectedBarsKeyRef.current = `${provider.provider_id}:${instrument.instrument_id}:${nextTimeframe}`;
    setSelected(instrument);
    setInterval(nextTimeframe);
    await Promise.all([
      loadBars(provider.provider_id, instrument, nextTimeframe),
      loadMarketDetails(provider, instrument),
    ]);
  };

  const selectTimeframe = (timeframe: CanonicalTimeframe) => {
    if (!source || !selected || timeframe === interval) return;
    fallback.current = null; setRouteNotice('');
    selectedBarsKeyRef.current = `${source.provider_id}:${selected.instrument_id}:${timeframe}`;
    setInterval(timeframe);
    void loadBars(source.provider_id, selected, timeframe);
  };

  const refresh = () => {
    if (source && selected) void Promise.all([
      loadBars(source.provider_id, selected, interval, { live: true }),
      loadMarketDetails(source, selected),
    ]);
  };

  return <section className="market-page">
    <header className="route-title"><h2>市场行情</h2>{routeNotice && <small role="status">　{routeNotice}</small>}</header>

    <section className="market-query-panel" aria-label="市场行情查询">
      <div className="market-scope-switch" aria-label="先选择市场分区">{availableMarketFilters.map((item) => <button key={item} type="button" className={marketFilter === item ? 'is-active' : ''} onClick={() => selectMarket(item)}>{item}</button>)}</div>
      <label className="market-source-picker"><span><Database size={15} /> 数据源</span><select value={marketFilter === 'A 股' && !pinned ? 'auto' : sourceId} disabled={loadingProviders || !availableSources.length} onChange={(event) => selectSource(event.target.value)} aria-label="选择当前市场分区兼容的数据源">{marketFilter === 'A 股' && <option value="auto">自动 · {source ? displayProvider(source) : '暂无可用来源'}</option>}{availableSources.map((provider) => <option key={provider.provider_id} value={provider.provider_id}>{displayProvider(provider)} · {provider.quality_tier}</option>)}</select></label>
      <form className="market-search-bar" onSubmit={(event) => { event.preventDefault(); void searchInstrument(); }}><div className="market-search-field"><label><Search size={17} /><input value={query} onFocus={openSuggestions} onBlur={closeSuggestions} onChange={(event) => { setQuery(event.target.value); setSuggestionsOpen(true); }} placeholder={searchPlaceholder(source, marketFilter)} aria-label="搜索市场标的" aria-autocomplete="list" aria-expanded={suggestionsOpen && instrumentAutocompleteEnabled} /></label>{suggestionsOpen && instrumentAutocompleteEnabled && query.trim() && <div className="market-search-suggestions" role="listbox" aria-label="市场标的模糊查询结果">{loadingSuggestions ? <p>正在查询当前来源的公开标的目录…</p> : suggestions.length ? suggestions.map((instrument) => <button key={instrument.instrument_id} type="button" role="option" onMouseDown={(event) => event.preventDefault()} onClick={() => { setQuery(instrument.symbol); setSuggestionsOpen(false); void openInstrument(instrument); }}><strong>{formatInstrumentSymbol(instrument.symbol, instrument.venue_id)}</strong><span>{instrument.display_name}</span><small>{instrument.venue_id} · {instrument.quote_currency}</small></button>) : <p>未找到当前来源可用的匹配标的</p>}</div>}</div><button data-tone="info" className="primary-button" type="submit" disabled={!source || loadingProviders}><Search size={15} /> 搜索</button></form>
    </section>

    <div className="market-workspace">
      <section className="market-workspace__main">
        {!selected ? <section className="market-search-empty"><Search size={23} /><h3>搜索后展示市场行情</h3><p>{searchMessage}</p>{source && <span>请输入与当前市场分区及数据源相匹配的代码、名称或 instrument_id。</span>}</section> : <>
          <section className="market-instrument-strip"><div><span className="market-instrument-strip__market">{selected.venue_id}</span><strong>{formatInstrumentSymbol(selected.symbol, selected.venue_id)}</strong><span>{selected.display_name}</span></div><code>{selected.instrument_id}</code><div className="market-instrument-strip__quote"><span>LAST</span><strong>{chartBars.length ? formatPrice(latest, precision) : '—'}</strong><em className={change >= 0 ? 'is-positive' : 'is-negative'}>{chartBars.length ? `${change >= 0 ? '+' : ''}${change.toFixed(2)}%` : '—'}</em></div><button type="button" className={`toolbar-button market-watchlist-toggle${watchlistItems.some((item) => item.instrument_id === selected.instrument_id) ? ' is-active' : ''}`} onClick={() => void toggleSelectedWatchlist()}><Star size={14} fill={watchlistItems.some((item) => item.instrument_id === selected.instrument_id) ? 'currentColor' : 'none'} /> {watchlistItems.some((item) => item.instrument_id === selected.instrument_id) ? '已收藏' : '加入自选'}</button></section>
          <div className="market-toolbar"><div className="segmented-control market-timeframe-control" aria-label="K 线周期选择">{supportedTimeframes.map((item) => <button key={item} type="button" onClick={() => selectTimeframe(item)} className={interval === item ? 'is-active' : ''}>{item}</button>)}</div><div><span className={`status-chip${marketRealtimeActive ? ' status-chip--success' : ''}`}>{loadingLiveBars ? '同步中' : marketRealtimeActive ? '实时 · 3 秒' : '降频 · 60 秒'}</span><button className="toolbar-button" type="button" onClick={refresh} disabled={loadingBars || loadingLiveBars}><RefreshCw size={15} className={loadingLiveBars ? 'is-spinning' : ''} /> {loadingBars ? '读取中' : '刷新行情'}</button></div></div>
          {chartBars.length ? <section className="market-data-layout"><main className="market-chart-card"><InteractiveCandlestickChart name={selected.display_name} symbol={formatInstrumentSymbol(selected.symbol, selected.venue_id)} timeframe={interval} bars={barsResult?.bars ?? []} quoteCurrency={selected.quote_currency} showIndicators /><footer className="market-chart-meta"><span><i className="legend-line" /> 可选技术指标</span><span><i className="legend-volume" /> {hasReportedVolume ? '成交量' : '成交量：数据源未提供'}</span><span><i className="legend-dot" /> {displayProvider(chartProvider!)}</span><span><Check size={12} /> {latestBar?.quality_status ?? '—'}</span><span>{barsResult?.history_complete ? '完整公开历史' : '来源可用历史窗口'} · {barsResult?.history_row_count ?? chartBars.length} 根</span><span>延迟 {barsResult?.provider_latency_ms ?? '—'} ms</span><span>{latestBar?.source.transformer_version ?? '—'}</span></footer></main></section> : <section className="market-search-empty"><CandlestickChart size={23} /><h3>{loadingBars ? '正在读取规范 K 线…' : '暂无可展示的 K 线'}</h3><p>{searchMessage}</p><button className="secondary-button" type="button" onClick={refresh} disabled={loadingBars}><RefreshCw size={15} /> 重试</button></section>}
        </>}
      </section>
      <aside className="market-depth-tape-aside" aria-label="盘口与逐笔成交">
        <MarketDepthTapePanel
          key={sourceId + ':' + selected?.instrument_id}
          instrument={selected?.instrument_id ?? ''}
          source={sourceId}
          canTradeTick={Boolean(source?.supported_data_kinds.includes('TICK')) && !(sourceId === 'tencent_cn_public' && selected?.venue_id === 'CN.BSE')}
          orderBook={orderBook}
          orderBookLoading={loadingOrderBook}
          orderBookMessage={orderBookMessage}
          tradeTape={tradeTape}
          tradeTapeLoading={loadingTradeTape}
          tradeTapeMessage={tradeTapeMessage}
          quoteCurrency={selected?.quote_currency ?? null}
          volumeUnit={selected?.volume_unit ?? null}
        />
      </aside>
      <aside className="market-quick-jump" aria-label="自选快捷跳转">
        <header><div><span className="eyebrow">WATCHLIST</span><h3>自选快捷跳转</h3></div><span>{watchlistItems.length}</span></header>
        <p>{watchlistRealtimeActive ? '交易时段内每 3 秒刷新报价；点击标的可直接切换行情与 K 线。' : '非交易时段每 60 秒检查一次；点击标的可直接切换行情与 K 线。'}</p>
        <div className="market-quick-jump__list">{loadingWatchlist ? <p>正在读取自选…</p> : watchlistItems.length ? watchlistItems.map((item) => {
          const changePercent = Number(item.quote?.change_percent ?? NaN);
          const positive = Number.isFinite(changePercent) && changePercent >= 0;
          const providerAvailable = item.asset_class === 'EQUITY' && item.venue_id.startsWith('CN.')
            ? Boolean(pinned && source && providerSupportsMarket(source, 'A 股') || defaultCnProvider(providers, health.current))
            : providers.some((provider) => provider.provider_id === item.provider_id && provider.status === 'ENABLED');
          return <button key={item.instrument_id} type="button" className={`market-quick-jump__item${selected?.instrument_id === item.instrument_id ? ' is-active' : ''}`} onClick={() => void openWatchlistItem(item)} disabled={!providerAvailable} title={providerAvailable ? `查看 ${formatInstrumentSymbol(item.symbol, item.venue_id)} 行情` : `${item.provider_id} 当前不可用`}><span><strong>{formatInstrumentSymbol(item.symbol, item.venue_id)}</strong><small>{item.display_name}{item.quote?.provider_id === 'tencent_cn_public' ? ' · 腾讯' : ''}</small></span><span className="market-quick-jump__quote"><strong>{formatWatchlistPrice(item)}</strong><em className={positive ? 'is-positive' : 'is-negative'}>{Number.isFinite(changePercent) ? `${positive ? '+' : ''}${changePercent.toFixed(2)}%` : '—'}</em></span></button>;
        }) : <p>暂无自选标的。可在行情页打开标的后点击“加入自选”。</p>}</div>
      </aside>
    </div>
  </section>;
}
