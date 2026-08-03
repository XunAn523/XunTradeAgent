import { CandlestickChart, Check, Database, RefreshCw, Search, Star } from 'lucide-react';
import { useCallback, useEffect, useMemo, useState } from 'react';
import {
  type AssetClass,
  type CanonicalMarketBar,
  type CanonicalTimeframe,
  type CatalogInstrument,
  type WatchlistItem,
  addWatchlistItem,
  getMarketBars,
  listMarketProviders,
  listWatchlistItems,
  type MarketBarsResult,
  MarketApiError,
  type MarketProvider,
  removeWatchlistItem,
  searchMarketInstruments,
} from '../services/marketApi';
import InteractiveCandlestickChart from '../components/charts/InteractiveCandlestickChart';
import './pages.css';

const timeframeOrder: CanonicalTimeframe[] = ['1m', '5m', '15m', '30m', '1h', '4h', '1d', '1month'];
const marketFilters = ['全部', 'A 股', '期货', '加密货币', '美股', '外汇'] as const;
type MarketFilter = typeof marketFilters[number];
const assetClassByFilter: Record<MarketFilter, AssetClass | undefined> = {
  '全部': undefined,
  'A 股': 'EQUITY',
  '期货': 'FUTURE',
  '加密货币': 'CRYPTO',
  '美股': 'EQUITY',
  '外汇': 'FX_SPOT',
};

type ChartBar = [number, number, number, number];

function displayProvider(provider: MarketProvider) {
  if (provider.provider_id === 'eastmoney_public') return '东方财富 · A 股公开行情';
  return provider.provider_id;
}

function marketForInstrument(instrument: CatalogInstrument): Exclude<MarketFilter, '全部'> {
  if (instrument.asset_class === 'FUTURE') return '期货';
  if (instrument.asset_class === 'CRYPTO') return '加密货币';
  if (instrument.asset_class === 'FX_SPOT') return '外汇';
  return instrument.venue_id.startsWith('US.') ? '美股' : 'A 股';
}

function assetClassForFilter(filter: MarketFilter): AssetClass | undefined {
  return assetClassByFilter[filter];
}

function formatPrice(value: number, precision: number) {
  return value.toLocaleString('en-US', { minimumFractionDigits: precision, maximumFractionDigits: precision });
}

function precisionFor(bars: CanonicalMarketBar[]) {
  return Math.min(8, Math.max(2, ...bars.map((bar) => (bar.close.split('.')[1]?.length ?? 0))));
}

function formatQuoteNumber(value: string | null, fractionDigits = 2) {
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric.toLocaleString('zh-CN', { minimumFractionDigits: fractionDigits, maximumFractionDigits: fractionDigits }) : '—';
}

function formatQuoteCompact(value: string | null) {
  const numeric = Number(value);
  if (!Number.isFinite(numeric)) return '—';
  const units: Array<[number, string]> = [[100_000_000, '亿'], [10_000, '万']];
  const unit = units.find(([threshold]) => Math.abs(numeric) >= threshold);
  return unit ? `${(numeric / unit[0]).toFixed(2)}${unit[1]}` : numeric.toLocaleString('zh-CN', { maximumFractionDigits: 0 });
}

function apiErrorMessage(error: unknown) {
  if (error instanceof MarketApiError) {
    return error.code ? `${error.code}：${error.message}` : error.message;
  }
  return '市场数据请求失败，请稍后重试。';
}

export default function MarketCanvasPage() {
  const [providers, setProviders] = useState<MarketProvider[]>([]);
  const [sourceId, setSourceId] = useState('');
  const [marketFilter, setMarketFilter] = useState<MarketFilter>('全部');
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

  const source = providers.find((provider) => provider.provider_id === sourceId) ?? null;
  const aShareAutocompleteEnabled = source?.provider_id === 'eastmoney_public' && (marketFilter === '全部' || marketFilter === 'A 股');
  const aShareWatchlistEnabled = source?.provider_id === 'eastmoney_public' && marketFilter === 'A 股';
  const aShareWatchlistItems = useMemo(
    () => watchlistItems.filter((item) => item.asset_class === 'EQUITY' && item.venue_id.startsWith('CN.')),
    [watchlistItems],
  );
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

  const loadBars = useCallback(async (providerId: string, instrument: CatalogInstrument, timeframe: CanonicalTimeframe) => {
    setLoadingBars(true);
    setBarsResult(null);
    try {
      const result = await getMarketBars(providerId, instrument.instrument_id, timeframe);
      setBarsResult(result);
      setSearchMessage(result.bars.length ? '已读取规范 K 线。刷新仅使用 CACHE_FIRST，不会绕过数据源配额。' : '当前查询没有可展示的 K 线。');
    } catch (error) {
      setSearchMessage(apiErrorMessage(error));
    } finally {
      setLoadingBars(false);
    }
  }, []);

  const openInstrument = async (instrument: CatalogInstrument) => {
    if (!source) return;
    const providerTimeframes = new Set([...instrument.native_timeframes, ...instrument.derived_timeframes]);
    const nextTimeframe = providerTimeframes.has(interval) ? interval : instrument.native_timeframes.includes('1d') ? '1d' : instrument.native_timeframes[0];
    setSelected(instrument);
    setInterval(nextTimeframe);
    await loadBars(source.provider_id, instrument, nextTimeframe);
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

  useEffect(() => {
    let active = true;
    void listMarketProviders().then((result) => {
      if (!active) return;
      const enabled = result.providers.filter((provider) => provider.status === 'ENABLED');
      setProviders(enabled);
      const initial = enabled.find((provider) => provider.provider_id === 'eastmoney_public') ?? enabled[0];
      if (initial) {
        setSourceId(initial.provider_id);
        setInterval(initial.native_timeframes.includes('1d') ? '1d' : initial.native_timeframes[0] ?? '1m');
        setSearchMessage('请选择来源和市场范围，再输入 A 股代码、名称或交易所后缀进行搜索。');
      } else {
        setSearchMessage('后端没有返回已启用的数据来源。');
      }
    }).catch((error: unknown) => {
      if (active) setSearchMessage(apiErrorMessage(error));
    }).finally(() => {
      if (active) setLoadingProviders(false);
    });
    return () => { active = false; };
  }, []);

  useEffect(() => {
    void reloadWatchlist();
  }, [reloadWatchlist]);

  useEffect(() => {
    const keyword = query.trim();
    if (!keyword || !source || !aShareAutocompleteEnabled) {
      setSuggestions([]);
      setLoadingSuggestions(false);
      return undefined;
    }
    let active = true;
    const timer = window.setTimeout(() => {
      setLoadingSuggestions(true);
      void searchMarketInstruments(source.provider_id, keyword, 'EQUITY').then((result) => {
        if (!active) return;
        setSuggestions(result.instruments.filter((instrument) => instrument.venue_id.startsWith('CN.')));
      }).catch(() => {
        if (active) setSuggestions([]);
      }).finally(() => {
        if (active) setLoadingSuggestions(false);
      });
    }, 220);
    return () => { active = false; window.clearTimeout(timer); };
  }, [aShareAutocompleteEnabled, query, source]);

  useEffect(() => {
    if (aShareWatchlistEnabled) void reloadWatchlist();
  }, [aShareWatchlistEnabled, reloadWatchlist]);

  const clearSelection = (message: string) => {
    setSelected(null);
    setBarsResult(null);
    setSuggestions([]);
    setSearchMessage(message);
  };

  const searchInstrument = async () => {
    if (!source) return;
    const keyword = query.trim();
    if (!keyword) {
      clearSelection('请输入标的代码、名称或 instrument_id，例如 600519 或 贵州茅台。');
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

  const openWatchlistItem = async (item: WatchlistItem) => {
    if (!source) return;
    setQuery(item.symbol);
    await openInstrument({
      instrument_id: item.instrument_id,
      asset_class: item.asset_class,
      venue_id: item.venue_id,
      symbol: item.symbol,
      display_name: item.display_name,
      quote_currency: item.quote_currency,
      volume_unit: item.volume_unit,
      native_timeframes: source.native_timeframes,
      derived_timeframes: source.derived_timeframes,
    });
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

  const selectTimeframe = (timeframe: CanonicalTimeframe) => {
    if (!source || !selected || timeframe === interval) return;
    setInterval(timeframe);
    void loadBars(source.provider_id, selected, timeframe);
  };

  const refresh = () => {
    if (source && selected) void loadBars(source.provider_id, selected, interval);
  };

  return <section className="market-page">
    <header className="market-header">
      <div><span className="eyebrow">DATA HUB · MARKET</span><h2>市场行情</h2></div>
      <div className="market-header__stats"><span className={`status-chip${barsResult?.freshness === 'STALE' ? ' status-chip--warning' : ' status-chip--success'}`}>{loadingProviders ? '连接中' : barsResult?.cache_status ?? 'API 已连接'}</span></div>
    </header>

    <section className="market-query-panel" aria-label="市场行情查询">
      <label className="market-source-picker"><span><Database size={15} /> K 线数据来源</span><select value={sourceId} disabled={loadingProviders || !source} onChange={(event) => { const next = providers.find((provider) => provider.provider_id === event.target.value); setSourceId(event.target.value); setInterval(next?.native_timeframes.includes('1d') ? '1d' : next?.native_timeframes[0] ?? '1m'); clearSelection('数据来源已切换；请重新搜索标的。'); }} aria-label="选择 K 线数据来源">{providers.map((provider) => <option key={provider.provider_id} value={provider.provider_id}>{displayProvider(provider)} · {provider.quality_tier}</option>)}</select></label>
      <div className="market-scope-switch" aria-label="市场范围筛选">{marketFilters.map((item) => <button key={item} type="button" className={marketFilter === item ? 'is-active' : ''} onClick={() => { setMarketFilter(item); setSuggestionsOpen(false); clearSelection('市场范围已切换；请重新搜索标的。'); }}>{item}</button>)}</div>
      <form className="market-search-bar" onSubmit={(event) => { event.preventDefault(); void searchInstrument(); }}><div className="market-search-field"><label><Search size={17} /><input value={query} onFocus={() => setSuggestionsOpen(true)} onBlur={() => window.setTimeout(() => setSuggestionsOpen(false), 120)} onChange={(event) => { setQuery(event.target.value); setSuggestionsOpen(true); }} placeholder="输入 A 股代码或名称，例如 600519 / 贵州茅台" aria-label="搜索市场标的" aria-autocomplete="list" aria-expanded={suggestionsOpen && aShareAutocompleteEnabled} /></label>{suggestionsOpen && aShareAutocompleteEnabled && query.trim() && <div className="market-search-suggestions" role="listbox" aria-label="A 股模糊查询结果">{loadingSuggestions ? <p>正在查询 A 股目录与东财公开搜索…</p> : suggestions.length ? suggestions.map((instrument) => <button key={instrument.instrument_id} type="button" role="option" onMouseDown={(event) => event.preventDefault()} onClick={() => { setQuery(instrument.symbol); setSuggestionsOpen(false); void openInstrument(instrument); }}><strong>{instrument.symbol}</strong><span>{instrument.display_name}</span><small>{instrument.venue_id} · {instrument.quote_currency}</small></button>) : <p>未找到匹配的 A 股标的</p>}</div>}</div><button className="primary-button" type="submit" disabled={!source || loadingProviders}><Search size={15} /> 搜索</button></form>
    </section>

    {aShareWatchlistEnabled && <section className="a-share-watchlist" aria-label="A 股自选行情">
      <header><div><span className="eyebrow">A-SHARE WATCHLIST</span><h3>A 股 · 我的自选</h3></div><button type="button" className="toolbar-button" onClick={() => void reloadWatchlist()} disabled={loadingWatchlist}><RefreshCw size={14} /> 刷新自选</button></header>
      <div className="a-share-watchlist__rows">{loadingWatchlist ? <p>正在读取已保存自选与东财公开实时行情…</p> : aShareWatchlistItems.length ? aShareWatchlistItems.map((item) => { const quote = item.quote; const positive = Number(quote?.change_percent ?? 0) >= 0; return <button key={item.instrument_id} type="button" className="a-share-watchlist__quote" onClick={() => void openWatchlistItem(item)}><span className="a-share-watchlist__identity"><strong>{item.symbol}</strong><em>{item.display_name}</em><small>{item.venue_id}</small></span><span className="a-share-watchlist__price"><strong>{formatQuoteNumber(quote?.last ?? null)}</strong><em className={positive ? 'is-positive' : 'is-negative'}>{quote?.change_percent === null || quote?.change_percent === undefined ? '—' : `${positive ? '+' : ''}${formatQuoteNumber(quote.change_percent)}%`}</em></span><span><small>涨跌额</small><strong className={positive ? 'is-positive' : 'is-negative'}>{quote?.change === null || quote?.change === undefined ? '—' : `${positive ? '+' : ''}${formatQuoteNumber(quote.change)}`}</strong></span><span><small>成交量</small><strong>{formatQuoteCompact(quote?.volume ?? null)}</strong></span><span><small>成交额</small><strong>{formatQuoteCompact(quote?.turnover ?? null)}</strong></span><span><small>换手</small><strong>{quote?.turnover_rate === null || quote?.turnover_rate === undefined ? '—' : `${formatQuoteNumber(quote.turnover_rate)}%`}</strong></span></button>; }) : <p>暂无 A 股自选。搜索并打开标的后，点击右上角收藏按钮即可加入。</p>}</div>
    </section>}

    {!selected ? <section className="market-search-empty"><Search size={23} /><h3>搜索后展示市场行情</h3><p>{searchMessage}</p>{source?.provider_id === 'eastmoney_public' && <div><span>可直接搜索 A 股，例如：</span>{['600519', '688449', '000001'].map((symbol) => <button type="button" key={symbol} onClick={() => setQuery(symbol)}>{symbol}</button>)}</div>}</section> : <>
      <section className="market-instrument-strip"><div><span className="market-instrument-strip__market">{selected.venue_id}</span><strong>{selected.symbol}</strong><span>{selected.display_name}</span></div><code>{selected.instrument_id}</code><div className="market-instrument-strip__quote"><span>LAST</span><strong>{chartBars.length ? formatPrice(latest, precision) : '—'}</strong><em className={change >= 0 ? 'is-positive' : 'is-negative'}>{chartBars.length ? `${change >= 0 ? '+' : ''}${change.toFixed(2)}%` : '—'}</em></div><button type="button" className={`toolbar-button market-watchlist-toggle${watchlistItems.some((item) => item.instrument_id === selected.instrument_id) ? ' is-active' : ''}`} onClick={() => void toggleSelectedWatchlist()}><Star size={14} fill={watchlistItems.some((item) => item.instrument_id === selected.instrument_id) ? 'currentColor' : 'none'} /> {watchlistItems.some((item) => item.instrument_id === selected.instrument_id) ? '已收藏' : '加入自选'}</button></section>
      <div className="market-toolbar"><div className="segmented-control market-timeframe-control" aria-label="K 线周期选择">{supportedTimeframes.map((item) => <button key={item} type="button" onClick={() => selectTimeframe(item)} className={interval === item ? 'is-active' : ''}>{item}</button>)}</div><div><button className="toolbar-button" type="button" onClick={refresh} disabled={loadingBars}><RefreshCw size={15} /> {loadingBars ? '读取中' : '刷新行情'}</button></div></div>
      {chartBars.length ? <section className="market-data-layout"><main className="market-chart-card"><InteractiveCandlestickChart name={selected.display_name} symbol={selected.symbol} timeframe={interval} bars={barsResult?.bars ?? []} quoteCurrency={selected.quote_currency} /><footer className="market-chart-meta"><span><i className="legend-line" /> EMA 6</span><span><i className="legend-volume" /> 成交量</span><span><i className="legend-dot" /> {displayProvider(source!)}</span><span><Check size={12} /> {latestBar?.quality_status ?? '—'}</span><span>延迟 {barsResult?.provider_latency_ms ?? '—'} ms</span><span>{latestBar?.source.transformer_version ?? '—'}</span></footer></main></section> : <section className="market-search-empty"><CandlestickChart size={23} /><h3>{loadingBars ? '正在读取规范 K 线…' : '暂无可展示的 K 线'}</h3><p>{searchMessage}</p><button className="secondary-button" type="button" onClick={refresh} disabled={loadingBars}><RefreshCw size={15} /> 重试</button></section>}
    </>}
  </section>;
}
