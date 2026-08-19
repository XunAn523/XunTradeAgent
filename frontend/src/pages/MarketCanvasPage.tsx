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
  getMarketOrderBook,
  getMarketTradeTape,
  isMarketCollectionPending,
  listMarketProviders,
  listWatchlistItems,
  type MarketBarsResult,
  type MarketOrderBook,
  type MarketTradeTape,
  MarketApiError,
  type MarketProvider,
  removeWatchlistItem,
  searchMarketInstruments,
} from '../services/marketApi';
import { useSearchParams } from 'react-router-dom';
import InteractiveCandlestickChart from '../components/charts/InteractiveCandlestickChart';
import MarketDepthTapePanel from '../components/market/MarketDepthTapePanel';
import { formatInstrumentSymbol } from '../features/market-canvas/instrumentDisplay';
import {
  getRealtimePollingState,
  IDLE_MARKET_POLL_INTERVAL_MS,
  LIVE_MARKET_POLL_INTERVAL_MS,
} from '../features/market-canvas/tradingSession';
import './pages.css';
import './market-terminal.css';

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
  if (provider.provider_id === 'eastmoney_public') return 'A 股';
  if (provider.provider_id === 'tencent_us_public') return '美股';
  if (provider.asset_classes.includes('FUTURE')) return '期货';
  if (provider.asset_classes.length === 1 && provider.asset_classes[0] === 'FX_SPOT') return '外汇';
  return '全部';
}

function providerSupportsMarket(provider: MarketProvider, market: MarketFilter) {
  if (market === '全部') return true;
  if (market === 'A 股') return provider.provider_id === 'eastmoney_public';
  if (market === '美股') return provider.provider_id === 'tencent_us_public';
  if (market === '期货') return provider.asset_classes.includes('FUTURE');
  return provider.asset_classes.includes('FX_SPOT');
}

function preferredProviderForMarket(providers: MarketProvider[], market: MarketFilter) {
  const compatible = providers.filter((provider) => providerSupportsMarket(provider, market));
  const preferredId = market === 'A 股'
    ? 'eastmoney_public'
    : market === '美股'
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
  const selectedInstrumentKeyRef = useRef<string | null>(null);
  const selectedBarsKeyRef = useRef<string | null>(null);
  const pendingBarsRetryRef = useRef<number | null>(null);
  const pendingBarsAttemptRef = useRef(0);
  const [providers, setProviders] = useState<MarketProvider[]>([]);
  const [sourceId, setSourceId] = useState('');
  const [marketFilter, setMarketFilter] = useState<MarketFilter>('A 股');
  const [query, setQuery] = useState('');
  const [suggestions, setSuggestions] = useState<CatalogInstrument[]>([]);
  const [suggestionsOpen, setSuggestionsOpen] = useState(false);
  const [loadingSuggestions, setLoadingSuggestions] = useState(false);
  const [watchlistItems, setWatchlistItems] = useState<WatchlistItem[]>([]);
  const [loadingWatchlist, setLoadingWatchlist] = useState(false);
  const [selected, setSelected] = useState<CatalogInstrument | null>(null);
  const [barsResult, setBarsResult] = useState<MarketBarsResult | null>(null);
  const [interval, setInterval] = useState<CanonicalTimeframe>('1d');
  const [searchMessage, setSearchMessage] = useState('正在读取已启用的数据来源…');
  const [loadingProviders, setLoadingProviders] = useState(true);
  const [loadingBars, setLoadingBars] = useState(false);
  const [loadingLiveBars, setLoadingLiveBars] = useState(false);
  const [orderBook, setOrderBook] = useState<MarketOrderBook | null>(null);
  const [tradeTape, setTradeTape] = useState<MarketTradeTape | null>(null);
  const [loadingOrderBook, setLoadingOrderBook] = useState(false);
  const [loadingTradeTape, setLoadingTradeTape] = useState(false);
  const [orderBookMessage, setOrderBookMessage] = useState('请选择标的以读取真实盘口。');
  const [tradeTapeMessage, setTradeTapeMessage] = useState('请选择标的以读取真实逐笔成交。');
  const [marketRealtimeActive, setMarketRealtimeActive] = useState(false);
  const [watchlistRealtimeActive, setWatchlistRealtimeActive] = useState(false);

  const source = providers.find((provider) => provider.provider_id === sourceId) ?? null;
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

  const loadBars = useCallback(async (
    providerId: string,
    instrument: CatalogInstrument,
    timeframe: CanonicalTimeframe,
    options: { live?: boolean } = {},
  ) => {
    const instrumentKey = `${providerId}:${instrument.instrument_id}`;
    const targetKey = `${instrumentKey}:${timeframe}`;
    const isCurrentTarget = () => selectedInstrumentKeyRef.current === instrumentKey && selectedBarsKeyRef.current === targetKey;
    let waitingForCache = false;
    if (options.live) {
      setLoadingLiveBars(true);
    } else {
      setLoadingBars(true);
      setBarsResult(null);
    }
    try {
      const result = await getMarketBars(providerId, instrument.instrument_id, timeframe, {
        cachePolicy: options.live ? 'REFRESH' : 'CACHE_FIRST',
      });
      if (isMarketCollectionPending(result)) {
        if (!isCurrentTarget()) return;
        waitingForCache = true;
        const attempt = pendingBarsAttemptRef.current + 1;
        pendingBarsAttemptRef.current = attempt;
        if (!options.live) {
          setSearchMessage(`${result.message} 正在自动重试（第 ${attempt} 次）；无需再次点击搜索。`);
        }
        if (pendingBarsRetryRef.current !== null) window.clearTimeout(pendingBarsRetryRef.current);
        pendingBarsRetryRef.current = window.setTimeout(() => {
          pendingBarsRetryRef.current = null;
          if (isCurrentTarget()) void loadBars(providerId, instrument, timeframe, options);
        }, Math.min(4_000, Math.max(result.retry_after_ms, 500) * Math.min(4, 1 + Math.floor(attempt / 3))));
        return;
      }
      if (!isCurrentTarget()) return;
      if (pendingBarsRetryRef.current !== null) {
        window.clearTimeout(pendingBarsRetryRef.current);
        pendingBarsRetryRef.current = null;
      }
      pendingBarsAttemptRef.current = 0;
      setBarsResult(result);
      if (!options.live) {
        setSearchMessage(result.bars.length ? `已显示 ${result.bars.length} 根规范 K 线；交易时段内会自动刷新形成中的 K 线。` : '当前查询没有可展示的 K 线。');
      }
    } catch (error) {
      if (!isCurrentTarget()) return;
      if (!options.live) setSearchMessage(apiErrorMessage(error));
    } finally {
      if (options.live) setLoadingLiveBars(false);
      else if (!waitingForCache) setLoadingBars(false);
    }
  }, []);

  const loadOrderBook = useCallback(async (provider: MarketProvider, instrument: CatalogInstrument) => {
    const targetKey = `${provider.provider_id}:${instrument.instrument_id}`;
    const isCurrentTarget = () => selectedInstrumentKeyRef.current === targetKey;
    if (!provider.supported_data_kinds.includes('ORDER_BOOK')) {
      if (isCurrentTarget()) {
        setOrderBook(null);
        setOrderBookMessage('当前数据源未声明盘口能力，未展示模拟数据。');
      }
      return;
    }

    setLoadingOrderBook(true);
    try {
      for (let attempt = 0; attempt < 5; attempt += 1) {
        const result = await getMarketOrderBook(provider.provider_id, instrument.instrument_id);
        if (!isCurrentTarget()) return;
        if (!isMarketCollectionPending(result)) {
          setOrderBook(result);
          setOrderBookMessage(result.bids.length || result.asks.length ? '' : '当前来源未返回可展示的盘口档位。');
          return;
        }
        setOrderBookMessage(result.message);
        if (attempt < 4) await new Promise<void>((resolve) => window.setTimeout(resolve, Math.max(result.retry_after_ms, 250)));
      }
      if (isCurrentTarget()) setOrderBookMessage('盘口采集仍在等待缓存快照；将随下一次刷新继续读取。');
    } catch (error) {
      if (isCurrentTarget()) {
        setOrderBook(null);
        setOrderBookMessage(apiErrorMessage(error));
      }
    } finally {
      if (isCurrentTarget()) setLoadingOrderBook(false);
    }
  }, []);

  const loadTradeTape = useCallback(async (provider: MarketProvider, instrument: CatalogInstrument) => {
    const targetKey = `${provider.provider_id}:${instrument.instrument_id}`;
    const isCurrentTarget = () => selectedInstrumentKeyRef.current === targetKey;
    if (!provider.supported_data_kinds.includes('TICK')) {
      if (isCurrentTarget()) {
        setTradeTape(null);
        setTradeTapeMessage('当前数据源未声明逐笔成交能力，未展示模拟成交。');
      }
      return;
    }

    setLoadingTradeTape(true);
    try {
      for (let attempt = 0; attempt < 5; attempt += 1) {
        const result = await getMarketTradeTape(provider.provider_id, instrument.instrument_id);
        if (!isCurrentTarget()) return;
        if (!isMarketCollectionPending(result)) {
          setTradeTape(result);
          setTradeTapeMessage(result.trades.length ? '' : '当前来源未返回可展示的逐笔成交。');
          return;
        }
        setTradeTapeMessage(result.message);
        if (attempt < 4) await new Promise<void>((resolve) => window.setTimeout(resolve, Math.max(result.retry_after_ms, 250)));
      }
      if (isCurrentTarget()) setTradeTapeMessage('逐笔成交采集仍在等待缓存快照；将随下一次刷新继续读取。');
    } catch (error) {
      if (isCurrentTarget()) {
        setTradeTape(null);
        setTradeTapeMessage(apiErrorMessage(error));
      }
    } finally {
      if (isCurrentTarget()) setLoadingTradeTape(false);
    }
  }, []);

  const loadMarketDetails = useCallback(async (provider: MarketProvider, instrument: CatalogInstrument) => {
    await Promise.all([
      loadOrderBook(provider, instrument),
      loadTradeTape(provider, instrument),
    ]);
  }, [loadOrderBook, loadTradeTape]);

  useEffect(() => () => {
    if (pendingBarsRetryRef.current !== null) {
      window.clearTimeout(pendingBarsRetryRef.current);
      pendingBarsRetryRef.current = null;
    }
  }, []);

  const openInstrument = async (instrument: CatalogInstrument) => {
    if (!source) return;
    if (pendingBarsRetryRef.current !== null) {
      window.clearTimeout(pendingBarsRetryRef.current);
      pendingBarsRetryRef.current = null;
    }
    const instrumentKey = `${source.provider_id}:${instrument.instrument_id}`;
    const providerTimeframes = new Set([...instrument.native_timeframes, ...instrument.derived_timeframes]);
    const nextTimeframe = providerTimeframes.has(interval) ? interval : instrument.native_timeframes.includes('1d') ? '1d' : instrument.native_timeframes[0];
    selectedInstrumentKeyRef.current = instrumentKey;
    selectedBarsKeyRef.current = `${instrumentKey}:${nextTimeframe}`;
    pendingBarsAttemptRef.current = 0;
    setSelected(instrument);
    setInterval(nextTimeframe);
    await Promise.all([
      loadBars(source.provider_id, instrument, nextTimeframe),
      loadMarketDetails(source, instrument),
    ]);
  };

  const reloadWatchlist = useCallback(async () => {
    setLoadingWatchlist(true);
    try {
      const result = await listWatchlistItems();
      setWatchlistItems(result.items);
    } catch {
      setWatchlistItems([]);
    } finally {
      setLoadingWatchlist(false);
    }
  }, []);

  const refreshWatchlistQuotes = useCallback(async () => {
    try {
      const result = await listWatchlistItems();
      setWatchlistItems(result.items);
    } catch {
      // Keep the last valid quote snapshot visible while a public Provider is transiently unavailable.
    }
  }, []);

  useEffect(() => {
    let active = true;
    void listMarketProviders().then((result) => {
      if (!active) return;
      const enabled = result.providers.filter((provider) => provider.status === 'ENABLED');
      setProviders(enabled);
      const requestedProvider = enabled.find((provider) => provider.provider_id === requestedProviderId);
      const initialMarket = requestedProvider ? defaultMarketFilter(requestedProvider) : 'A 股';
      const initial = requestedProvider ?? preferredProviderForMarket(enabled, initialMarket);
      if (initial) {
        setMarketFilter(initialMarket);
        setSourceId(initial.provider_id);
        setInterval(initial.native_timeframes.includes('1d') ? '1d' : initial.native_timeframes[0] ?? '1m');
        setSearchMessage('请先选择市场分区；系统会自动匹配默认数据源，也可在兼容数据源中切换。');
      } else {
        setSearchMessage('后端没有返回已启用的数据来源。');
      }
    }).catch((error: unknown) => {
      if (active) setSearchMessage(apiErrorMessage(error));
    }).finally(() => {
      if (active) setLoadingProviders(false);
    });
    return () => { active = false; };
  }, [requestedProviderId]);

  useEffect(() => {
    void reloadWatchlist();
  }, [reloadWatchlist]);

  useEffect(() => {
    let disposed = false;
    let timer: number | undefined;
    let refreshing = false;

    const schedule = async (refreshNow: boolean) => {
      if (!source || !selected) {
        if (!disposed) setMarketRealtimeActive(false);
        return;
      }
      const polling = getRealtimePollingState({
        providerId: source.provider_id,
        assetClass: selected.asset_class,
        venueId: selected.venue_id,
      });
      if (!disposed) setMarketRealtimeActive(polling.isTradingSession);
      if (refreshNow && polling.isTradingSession && document.visibilityState === 'visible' && !refreshing) {
        refreshing = true;
        try {
          await Promise.all([
            loadBars(source.provider_id, selected, interval, { live: true }),
            loadMarketDetails(source, selected),
          ]);
        } finally {
          refreshing = false;
        }
      }
      if (!disposed) timer = window.setTimeout(() => { void schedule(true); }, polling.pollIntervalMs);
    };
    const refreshOnFocus = () => {
      if (document.visibilityState !== 'visible') return;
      if (timer !== undefined) window.clearTimeout(timer);
      void schedule(true);
    };

    void schedule(false);
    document.addEventListener('visibilitychange', refreshOnFocus);
    return () => {
      disposed = true;
      if (timer !== undefined) window.clearTimeout(timer);
      document.removeEventListener('visibilitychange', refreshOnFocus);
    };
  }, [interval, loadBars, loadMarketDetails, selected, source]);

  const watchlistHasLiveSession = useMemo(() => watchlistItems.some((item) => getRealtimePollingState({
    providerId: item.provider_id,
    assetClass: item.asset_class,
    venueId: item.venue_id,
  }).isTradingSession), [watchlistItems]);

  useEffect(() => {
    let disposed = false;
    let timer: number | undefined;
    let refreshing = false;
    const schedule = async (refreshNow: boolean) => {
      if (!disposed) setWatchlistRealtimeActive(watchlistHasLiveSession);
      if (refreshNow && watchlistHasLiveSession && document.visibilityState === 'visible' && !refreshing) {
        refreshing = true;
        try {
          await refreshWatchlistQuotes();
        } finally {
          refreshing = false;
        }
      }
      const waitMs = watchlistHasLiveSession ? LIVE_MARKET_POLL_INTERVAL_MS : IDLE_MARKET_POLL_INTERVAL_MS;
      if (!disposed) timer = window.setTimeout(() => { void schedule(true); }, waitMs);
    };
    const refreshOnFocus = () => {
      if (document.visibilityState !== 'visible') return;
      if (timer !== undefined) window.clearTimeout(timer);
      void schedule(true);
    };

    void schedule(false);
    document.addEventListener('visibilitychange', refreshOnFocus);
    return () => {
      disposed = true;
      if (timer !== undefined) window.clearTimeout(timer);
      document.removeEventListener('visibilitychange', refreshOnFocus);
    };
  }, [refreshWatchlistQuotes, watchlistHasLiveSession]);

  useEffect(() => {
    const keyword = query.trim();
    if (!keyword || !source || !instrumentAutocompleteEnabled) {
      setSuggestions([]);
      setLoadingSuggestions(false);
      return undefined;
    }
    let active = true;
    const timer = window.setTimeout(() => {
      setLoadingSuggestions(true);
      void searchMarketInstruments(source.provider_id, keyword, assetClassForFilter(marketFilter)).then((result) => {
        if (!active) return;
        setSuggestions(result.instruments.filter((instrument) => marketFilter === '全部' || marketForInstrument(instrument) === marketFilter));
      }).catch(() => {
        if (active) setSuggestions([]);
      }).finally(() => {
        if (active) setLoadingSuggestions(false);
      });
    }, 220);
    return () => { active = false; window.clearTimeout(timer); };
  }, [instrumentAutocompleteEnabled, marketFilter, query, source]);

  useEffect(() => {
    const requestKey = requestedInstrumentId ? `${requestedProviderId}:${requestedInstrumentId}` : '';
    if (!requestKey) {
      autoOpenRequestRef.current = null;
      return;
    }
    if (!source || autoOpenRequestRef.current === requestKey) return;

    autoOpenRequestRef.current = requestKey;
    let active = true;
    const candidates = [requestedInstrumentId, requestedSymbol].filter((candidate, index, values) => candidate && values.indexOf(candidate) === index);
    setQuery(requestedSymbol || requestedInstrumentId);
    setSuggestionsOpen(false);
    setSearchMessage('正在从自选资产加载对应标的行情…');

    void (async () => {
      try {
        let instrument: CatalogInstrument | undefined;
        for (const candidate of candidates) {
          const result = await searchMarketInstruments(source.provider_id, candidate);
          instrument = result.instruments.find((item) => item.instrument_id === requestedInstrumentId) ?? result.instruments[0];
          if (instrument) break;
        }
        if (!active) return;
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
        if (active) setSearchMessage(apiErrorMessage(error));
      }
    })();

    return () => { active = false; };
  }, [loadBars, requestedInstrumentId, requestedProviderId, requestedSymbol, source]);

  const clearSelection = (message: string) => {
    selectedInstrumentKeyRef.current = null;
    selectedBarsKeyRef.current = null;
    pendingBarsAttemptRef.current = 0;
    if (pendingBarsRetryRef.current !== null) {
      window.clearTimeout(pendingBarsRetryRef.current);
      pendingBarsRetryRef.current = null;
    }
    setSelected(null);
    setBarsResult(null);
    setLoadingBars(false);
    setOrderBook(null);
    setTradeTape(null);
    setLoadingOrderBook(false);
    setLoadingTradeTape(false);
    setOrderBookMessage('请选择标的以读取真实盘口。');
    setTradeTapeMessage('请选择标的以读取真实逐笔成交。');
    setSuggestions([]);
    setSearchMessage(message);
  };

  const selectMarket = (market: Exclude<MarketFilter, '全部'>) => {
    const next = preferredProviderForMarket(providers, market);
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
    const next = availableSources.find((provider) => provider.provider_id === providerId);
    if (!next) return;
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
    try {
      const result = await searchMarketInstruments(source.provider_id, keyword, assetClassForFilter(marketFilter));
      const instrument = result.instruments.find((item) => marketFilter === '全部' || marketForInstrument(item) === marketFilter);
      if (!instrument) {
        setSearchMessage(`当前来源与市场范围内未找到“${keyword}”。请检查代码、名称或数据来源。`);
        return;
      }
      setSuggestionsOpen(false);
      await openInstrument(instrument);
    } catch (error) {
      setSearchMessage(apiErrorMessage(error));
    }
  };

  const toggleSelectedWatchlist = async () => {
    if (!selected || !source) return;
    try {
      const existing = watchlistItems.some((item) => item.instrument_id === selected.instrument_id);
      const result = existing
        ? await removeWatchlistItem(selected.instrument_id)
        : await addWatchlistItem(selected.instrument_id, source.provider_id);
      setWatchlistItems(result.items);
    } catch (error) {
      setSearchMessage(apiErrorMessage(error));
    }
  };

  const openWatchlistItem = async (item: WatchlistItem) => {
    const provider = providers.find((candidate) => candidate.provider_id === item.provider_id && candidate.status === 'ENABLED');
    if (!provider) {
      setSearchMessage(`自选标的“${item.symbol}”的数据来源当前不可用。`);
      return;
    }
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
    if (pendingBarsRetryRef.current !== null) {
      window.clearTimeout(pendingBarsRetryRef.current);
      pendingBarsRetryRef.current = null;
    }
    selectedInstrumentKeyRef.current = `${provider.provider_id}:${instrument.instrument_id}`;
    selectedBarsKeyRef.current = `${provider.provider_id}:${instrument.instrument_id}:${nextTimeframe}`;
    pendingBarsAttemptRef.current = 0;
    setSelected(instrument);
    setInterval(nextTimeframe);
    await Promise.all([
      loadBars(provider.provider_id, instrument, nextTimeframe),
      loadMarketDetails(provider, instrument),
    ]);
  };

  const selectTimeframe = (timeframe: CanonicalTimeframe) => {
    if (!source || !selected || timeframe === interval) return;
    selectedBarsKeyRef.current = `${source.provider_id}:${selected.instrument_id}:${timeframe}`;
    pendingBarsAttemptRef.current = 0;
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
    <header className="route-title"><h2>市场行情</h2></header>

    <section className="market-query-panel" aria-label="市场行情查询">
      <div className="market-scope-switch" aria-label="先选择市场分区">{availableMarketFilters.map((item) => <button key={item} type="button" className={marketFilter === item ? 'is-active' : ''} onClick={() => selectMarket(item)}>{item}</button>)}</div>
      <label className="market-source-picker"><span><Database size={15} /> 数据源</span><select value={sourceId} disabled={loadingProviders || !availableSources.length} onChange={(event) => selectSource(event.target.value)} aria-label="选择当前市场分区兼容的数据源">{availableSources.map((provider) => <option key={provider.provider_id} value={provider.provider_id}>{displayProvider(provider)} · {provider.quality_tier}</option>)}</select></label>
      <form className="market-search-bar" onSubmit={(event) => { event.preventDefault(); void searchInstrument(); }}><div className="market-search-field"><label><Search size={17} /><input value={query} onFocus={() => setSuggestionsOpen(true)} onBlur={() => window.setTimeout(() => setSuggestionsOpen(false), 120)} onChange={(event) => { setQuery(event.target.value); setSuggestionsOpen(true); }} placeholder={searchPlaceholder(source, marketFilter)} aria-label="搜索市场标的" aria-autocomplete="list" aria-expanded={suggestionsOpen && instrumentAutocompleteEnabled} /></label>{suggestionsOpen && instrumentAutocompleteEnabled && query.trim() && <div className="market-search-suggestions" role="listbox" aria-label="市场标的模糊查询结果">{loadingSuggestions ? <p>正在查询当前来源的公开标的目录…</p> : suggestions.length ? suggestions.map((instrument) => <button key={instrument.instrument_id} type="button" role="option" onMouseDown={(event) => event.preventDefault()} onClick={() => { setQuery(instrument.symbol); setSuggestionsOpen(false); void openInstrument(instrument); }}><strong>{formatInstrumentSymbol(instrument.symbol, instrument.venue_id)}</strong><span>{instrument.display_name}</span><small>{instrument.venue_id} · {instrument.quote_currency}</small></button>) : <p>未找到当前来源可用的匹配标的</p>}</div>}</div><button className="primary-button" type="submit" disabled={!source || loadingProviders}><Search size={15} /> 搜索</button></form>
    </section>

    <div className="market-workspace">
      <section className="market-workspace__main">
        {!selected ? <section className="market-search-empty"><Search size={23} /><h3>搜索后展示市场行情</h3><p>{searchMessage}</p>{source && <span>请输入与当前市场分区及数据源相匹配的代码、名称或 instrument_id。</span>}</section> : <>
          <section className="market-instrument-strip"><div><span className="market-instrument-strip__market">{selected.venue_id}</span><strong>{formatInstrumentSymbol(selected.symbol, selected.venue_id)}</strong><span>{selected.display_name}</span></div><code>{selected.instrument_id}</code><div className="market-instrument-strip__quote"><span>LAST</span><strong>{chartBars.length ? formatPrice(latest, precision) : '—'}</strong><em className={change >= 0 ? 'is-positive' : 'is-negative'}>{chartBars.length ? `${change >= 0 ? '+' : ''}${change.toFixed(2)}%` : '—'}</em></div><button type="button" className={`toolbar-button market-watchlist-toggle${watchlistItems.some((item) => item.instrument_id === selected.instrument_id) ? ' is-active' : ''}`} onClick={() => void toggleSelectedWatchlist()}><Star size={14} fill={watchlistItems.some((item) => item.instrument_id === selected.instrument_id) ? 'currentColor' : 'none'} /> {watchlistItems.some((item) => item.instrument_id === selected.instrument_id) ? '已收藏' : '加入自选'}</button></section>
          <div className="market-toolbar"><div className="segmented-control market-timeframe-control" aria-label="K 线周期选择">{supportedTimeframes.map((item) => <button key={item} type="button" onClick={() => selectTimeframe(item)} className={interval === item ? 'is-active' : ''}>{item}</button>)}</div><div><span className={`status-chip${marketRealtimeActive ? ' status-chip--success' : ''}`}>{loadingLiveBars ? '同步中' : marketRealtimeActive ? '实时 · 3 秒' : '降频 · 60 秒'}</span><button className="toolbar-button" type="button" onClick={refresh} disabled={loadingBars || loadingLiveBars}><RefreshCw size={15} className={loadingLiveBars ? 'is-spinning' : ''} /> {loadingBars ? '读取中' : '刷新行情'}</button></div></div>
          {chartBars.length ? <section className="market-data-layout"><main className="market-chart-card"><InteractiveCandlestickChart name={selected.display_name} symbol={formatInstrumentSymbol(selected.symbol, selected.venue_id)} timeframe={interval} bars={barsResult?.bars ?? []} quoteCurrency={selected.quote_currency} showIndicators /><footer className="market-chart-meta"><span><i className="legend-line" /> 可选技术指标</span><span><i className="legend-volume" /> {hasReportedVolume ? '成交量' : '成交量：数据源未提供'}</span><span><i className="legend-dot" /> {displayProvider(source!)}</span><span><Check size={12} /> {latestBar?.quality_status ?? '—'}</span><span>{barsResult?.history_complete ? '完整公开历史' : '来源可用历史窗口'} · {barsResult?.history_row_count ?? chartBars.length} 根</span><span>延迟 {barsResult?.provider_latency_ms ?? '—'} ms</span><span>{latestBar?.source.transformer_version ?? '—'}</span></footer></main></section> : <section className="market-search-empty"><CandlestickChart size={23} /><h3>{loadingBars ? '正在读取规范 K 线…' : '暂无可展示的 K 线'}</h3><p>{searchMessage}</p><button className="secondary-button" type="button" onClick={refresh} disabled={loadingBars}><RefreshCw size={15} /> 重试</button></section>}
        </>}
      </section>
      <aside className="market-depth-tape-aside" aria-label="盘口与逐笔成交">
        <MarketDepthTapePanel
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
          const changePercent = Number(item.quote?.change_percent);
          const positive = Number.isFinite(changePercent) && changePercent >= 0;
          const providerAvailable = providers.some((provider) => provider.provider_id === item.provider_id && provider.status === 'ENABLED');
          return <button key={item.instrument_id} type="button" className={`market-quick-jump__item${selected?.instrument_id === item.instrument_id ? ' is-active' : ''}`} onClick={() => void openWatchlistItem(item)} disabled={!providerAvailable} title={providerAvailable ? `查看 ${formatInstrumentSymbol(item.symbol, item.venue_id)} 行情` : `${item.provider_id} 当前不可用`}><span><strong>{formatInstrumentSymbol(item.symbol, item.venue_id)}</strong><small>{item.display_name}</small></span><span className="market-quick-jump__quote"><strong>{formatWatchlistPrice(item)}</strong><em className={positive ? 'is-positive' : 'is-negative'}>{Number.isFinite(changePercent) ? `${positive ? '+' : ''}${changePercent.toFixed(2)}%` : '—'}</em></span></button>;
        }) : <p>暂无自选标的。可在行情页打开标的后点击“加入自选”。</p>}</div>
      </aside>
    </div>
  </section>;
}
