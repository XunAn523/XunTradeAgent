import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { ArrowDown, ArrowUp, Check, ChevronDown, Database, LoaderCircle, Minus, Plus, RefreshCw, ShieldCheck, TriangleAlert, X } from 'lucide-react';
import {
  type CanonicalMarketBar,
  type CanonicalTimeframe,
  type CatalogInstrument,
  type MarketOrderBook,
  type MarketProvider,
  type WatchlistItem,
  getMarketBars,
  getMarketOrderBook,
  isMarketCollectionPending,
  listMarketProviders,
  listWatchlistItems,
} from '../services/marketApi';
import {
  type TradingAccountBinding,
  type TradingConnection,
  type TradingOrder,
  TradingApiError,
  listTradingConnectionAccounts,
  listTradingConnections,
  listTradingOrders,
  submitTradingOrder,
} from '../services/tradingApi';
import { getRealtimePollingState, IDLE_MARKET_POLL_INTERVAL_MS, LIVE_MARKET_POLL_INTERVAL_MS } from '../features/market-canvas/tradingSession';
import { formatInstrumentSymbol } from '../features/market-canvas/instrumentDisplay';
import MarketInstrumentAutocomplete from '../components/market/MarketInstrumentAutocomplete';
import InteractiveCandlestickChart from '../components/charts/InteractiveCandlestickChart';
import { useRequestScope } from '../hooks/useRequestScope';
import { useSerialPolling } from '../hooks/useSerialPolling';
import { useWatchlistWarmup } from '../hooks/useWatchlistWarmup';
import { requestDelay } from '../hooks/requestDelay';
import PAWorkflowPanel from '../components/PAWorkflowPanel';

const timeframeOptions: CanonicalTimeframe[] = ['1m', '5m', '15m', '30m', '1h', '4h', '1d', '1month'];

type TerminalInstrument = { provider: MarketProvider; instrument: CatalogInstrument };
type TerminalTab = 'orders' | 'events';

function terminalInstrumentKey(target: TerminalInstrument) {
  return `${target.provider.provider_id}:${target.instrument.instrument_id}`;
}

function terminalBarsKey(target: TerminalInstrument, timeframe: CanonicalTimeframe) {
  return `${terminalInstrumentKey(target)}:${timeframe}`;
}

function asNumber(value: string | null | undefined) {
  if (value === null || value === undefined || value.trim() === '') return null;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : null;
}

function pricePrecision(value: number | null) {
  if (value === null) return 2;
  if (Math.abs(value) < 10) return 4;
  if (Math.abs(value) < 100) return 3;
  return 2;
}

function formatPrice(value: number | null) {
  if (value === null) return '—';
  return value.toLocaleString('zh-CN', {
    minimumFractionDigits: pricePrecision(value),
    maximumFractionDigits: pricePrecision(value),
  });
}

function formatDepthQuantity(value: string | null) {
  if (value === null || value.trim() === '') return '—';
  const quantity = Number(value);
  return Number.isFinite(quantity)
    ? quantity.toLocaleString('zh-CN', { maximumFractionDigits: 0 })
    : '—';
}

function providerLabel(provider: MarketProvider | undefined) {
  if (!provider) return '未连接数据源';
  if (provider.provider_id === 'eastmoney_public') return '东方财富 · A 股';
  if (provider.provider_id === 'tencent_cn_public') return '腾讯财经 · A 股';
  if (provider.provider_id === 'tencent_us_public') return '腾讯财经 · 美股';
  if (provider.provider_id === 'sina_public') return '新浪财经 · 外汇 / 期货';
  return provider.provider_id;
}

function errorMessage(error: unknown) {
  if (error instanceof TradingApiError) return error.code ? `${error.code}：${error.message}` : error.message;
  if (error instanceof Error) return error.message;
  return '请求失败，请稍后重试。';
}

function dateLabel(iso: string | undefined) {
  if (!iso) return '—';
  const date = new Date(iso);
  if (Number.isNaN(date.valueOf())) return '—';
  return new Intl.DateTimeFormat('zh-CN', { hour: '2-digit', minute: '2-digit', hourCycle: 'h23' }).format(date);
}

function timestampLabel(iso: string) {
  const date = new Date(iso);
  if (Number.isNaN(date.valueOf())) return iso;
  return new Intl.DateTimeFormat('zh-CN', {
    month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23',
  }).format(date);
}

function supportedTimeframes(target: TerminalInstrument | null) {
  if (!target) return [];
  const supported = new Set([...target.provider.native_timeframes, ...target.provider.derived_timeframes]);
  return timeframeOptions.filter((timeframe) => supported.has(timeframe));
}

function watchlistTarget(item: WatchlistItem, provider: MarketProvider): TerminalInstrument {
  return {
    provider,
    instrument: {
      instrument_id: item.instrument_id,
      asset_class: item.asset_class,
      venue_id: item.venue_id,
      symbol: item.symbol,
      display_name: item.display_name,
      quote_currency: item.quote_currency,
      volume_unit: item.volume_unit,
      native_timeframes: provider.native_timeframes,
      derived_timeframes: provider.derived_timeframes,
    },
  };
}

function TerminalChart({ bars, symbol, chartZoom, stopLoss, crosshair }: {
  bars: CanonicalMarketBar[];
  symbol: string;
  chartZoom: number;
  stopLoss: number | null;
  crosshair: boolean;
}) {
  const width = 900;
  const height = 430;
  const pad = { top: 24, right: 70, bottom: 34, left: 12 };
  const numericBars = bars.map((bar) => ({
    open: Number(bar.open), high: Number(bar.high), low: Number(bar.low), close: Number(bar.close), openTime: bar.open_time,
  })).filter((bar) => [bar.open, bar.high, bar.low, bar.close].every(Number.isFinite));
  const visibleCount = Math.max(16, Math.min(numericBars.length, Math.round(54 / chartZoom)));
  const visible = numericBars.slice(-visibleCount);
  if (!visible.length) return null;
  const bounds = [...visible.flatMap((bar) => [bar.low, bar.high]), ...(stopLoss !== null ? [stopLoss] : [])];
  const low = Math.min(...bounds);
  const high = Math.max(...bounds);
  const padding = Math.max((high - low) * .08, Math.abs(high || 1) * .002);
  const min = low - padding;
  const max = high + padding;
  const range = Math.max(max - min, Number.EPSILON);
  const usableWidth = width - pad.left - pad.right;
  const usableHeight = height - pad.top - pad.bottom;
  const step = usableWidth / visible.length;
  const y = (price: number) => pad.top + ((max - price) / range) * usableHeight;
  const average = visible.map((_, index) => visible.slice(Math.max(0, index - 5), index + 1).reduce((sum, bar) => sum + bar.close, 0) / Math.min(index + 1, 6));
  const maPoints = average.map((value, index) => `${pad.left + step * index + step / 2},${y(value)}`).join(' ');
  const latest = visible.at(-1)?.close ?? 0;
  const latestPrecision = pricePrecision(latest);

  return <svg className="terminal-chart" data-candle={latest >= visible[visible.length - 1].open ? 'up' : 'down'} viewBox={`0 0 ${width} ${height}`} role="img" aria-label={`${symbol} 实时 K 线图`}>
    {[0, .2, .4, .6, .8, 1].map((fraction) => <line key={fraction} x1={pad.left} x2={width - pad.right} y1={pad.top + usableHeight * fraction} y2={pad.top + usableHeight * fraction} className="terminal-chart__grid" />)}
    {[0, .25, .5, .75, 1].map((fraction) => <text key={fraction} x={width - pad.right + 9} y={pad.top + usableHeight * fraction + 4} className="terminal-chart__axis">{(max - range * fraction).toFixed(latestPrecision)}</text>)}
    {visible.map((bar, index) => {
      const candleX = pad.left + step * index + step / 2;
      const up = bar.close >= bar.open;
      const color = up ? 'var(--chart-up)' : 'var(--chart-down)';
      const top = y(Math.max(bar.open, bar.close));
      const bottom = y(Math.min(bar.open, bar.close));
      return <g key={`${bar.openTime}-${index}`}><line x1={candleX} x2={candleX} y1={y(bar.high)} y2={y(bar.low)} stroke={color} strokeWidth="1.4" /><rect x={candleX - Math.max(2.5, step * .25)} y={top} width={Math.max(4, step * .5)} height={Math.max(2, bottom - top)} fill={color} /></g>;
    })}
    <polyline points={maPoints} fill="none" stroke="var(--chart-average)" strokeWidth="2" strokeLinejoin="round" />
    <line x1={pad.left} x2={width - pad.right} y1={y(latest)} y2={y(latest)} className="terminal-chart__quote-line" />
    <rect x={width - pad.right + 4} y={y(latest) - 11} width="62" height="21" className="terminal-chart__quote-box" /><text x={width - pad.right + 35} y={y(latest) + 4} textAnchor="middle" className="terminal-chart__quote-text">{latest.toFixed(latestPrecision)}</text>
    {stopLoss !== null && <><line x1={pad.left} x2={width - pad.right} y1={y(stopLoss)} y2={y(stopLoss)} className="terminal-chart__stop-line" /><text x={pad.left + 8} y={y(stopLoss) - 7} className="terminal-chart__stop-text">SL · {formatPrice(stopLoss)}</text></>}
    {crosshair && <g className="terminal-chart__crosshair"><line x1={width * .56} x2={width * .56} y1={pad.top} y2={height - pad.bottom} /><line x1={pad.left} x2={width - pad.right} y1={height * .46} y2={height * .46} /><circle cx={width * .56} cy={height * .46} r="4" /></g>}
    <text x={pad.left} y={height - 12} className="terminal-chart__axis">{dateLabel(visible[0]?.openTime)}</text><text x={width * .48} y={height - 12} textAnchor="middle" className="terminal-chart__axis">{dateLabel(visible[Math.floor(visible.length / 2)]?.openTime)}</text><text x={width - pad.right} y={height - 12} textAnchor="end" className="terminal-chart__axis">{dateLabel(visible.at(-1)?.openTime)}</text>
  </svg>;
}

function OrderBookPanel({
  snapshot,
  loading,
  message,
}: {
  snapshot: MarketOrderBook | null;
  loading: boolean;
  message: string;
}) {
  const hasDepth = Boolean(snapshot && (snapshot.asks.length || snapshot.bids.length));
  const isLastValidSnapshot = snapshot?.snapshot_status === 'LAST_VALID_SNAPSHOT';
  const maxDepth = Math.max(
    snapshot?.asks.reduce((current, level) => Math.max(current, level.level), 0) ?? 0,
    snapshot?.bids.reduce((current, level) => Math.max(current, level.level), 0) ?? 0,
  );
  const depthLabel = maxDepth > 1 ? `L1 ${maxDepth}档` : 'L1 买一 / 卖一';
  return <section className="terminal-order-book" aria-label="实时五档盘口">
    <header><strong>盘口 · {depthLabel}</strong><span className={isLastValidSnapshot ? 'is-snapshot' : ''}>{loading ? '同步中' : isLastValidSnapshot ? '最近有效快照' : snapshot ? timestampLabel(snapshot.observed_at) : '不可用'}</span></header>
    {hasDepth && snapshot ? <div className="terminal-order-book__depth">
      <div className="terminal-order-book__side is-ask"><div className="terminal-order-book__columns"><span>卖盘</span><span>价格</span><span>数量</span></div>{[...snapshot.asks].sort((left, right) => right.level - left.level).map((level) => <div className="terminal-order-book__level" key={`ask-${level.level}`}><span>卖{level.level}</span><strong>{formatPrice(asNumber(level.price))}</strong><span>{formatDepthQuantity(level.quantity)}</span></div>)}</div>
      <div className="terminal-order-book__side is-bid"><div className="terminal-order-book__columns"><span>买盘</span><span>价格</span><span>数量</span></div>{[...snapshot.bids].sort((left, right) => left.level - right.level).map((level) => <div className="terminal-order-book__level" key={`bid-${level.level}`}><span>买{level.level}</span><strong>{formatPrice(asNumber(level.price))}</strong><span>{formatDepthQuantity(level.quantity)}</span></div>)}</div>
    </div> : <p className="terminal-order-book__state">{message}</p>}
    <footer>{snapshot ? isLastValidSnapshot ? `最后有效帧 · ${timestampLabel(snapshot.observed_at)} · 仅展示` : `来源延迟 ${snapshot.provider_latency_ms} ms · 仅展示` : '不使用模拟盘口数据'}</footer>
  </section>;
}

export default function TradingTerminalPage() {
  const [providers, setProviders] = useState<MarketProvider[]>([]);
  const [watchlist, setWatchlist] = useState<WatchlistItem[]>([]);
  useWatchlistWarmup(watchlist, setWatchlist);
  const [connections, setConnections] = useState<TradingConnection[]>([]);
  const [accounts, setAccounts] = useState<TradingAccountBinding[]>([]);
  const [accountsConnectionId, setAccountsConnectionId] = useState('');
  const [connectionId, setConnectionId] = useState('');
  const [accountBindingId, setAccountBindingId] = useState('');
  const [orders, setOrders] = useState<TradingOrder[]>([]);
  const [ordersKey, setOrdersKey] = useState<string | null>(null);
  const [sourceId, setSourceId] = useState('');
  const [selected, setSelected] = useState<TerminalInstrument | null>(null);
  const [bars, setBars] = useState<CanonicalMarketBar[]>([]);
  const [barsKey, setBarsKey] = useState<string | null>(null);
  const [orderBook, setOrderBook] = useState<MarketOrderBook | null>(null);
  const [orderBookKey, setOrderBookKey] = useState<string | null>(null);
  const [query, setQuery] = useState('');
  const [timeframe, setTimeframe] = useState<CanonicalTimeframe>('1m');
  const [quantity, setQuantity] = useState('100');
  const [stopLoss, setStopLoss] = useState('');
  const [takeProfit, setTakeProfit] = useState('');
  const [side, setSide] = useState<'BUY' | 'SELL'>('BUY');
  const [orderType, setOrderType] = useState<'MARKET' | 'LIMIT'>('MARKET');
  const [limitPrice, setLimitPrice] = useState('');
  const [tab, setTab] = useState<TerminalTab>('orders');
  const [loading, setLoading] = useState(true);
  const [loadingBars, setLoadingBars] = useState(false);
  const [loadingOrderBook, setLoadingOrderBook] = useState(false);
  const [orderBookMessage, setOrderBookMessage] = useState('请选择 A 股标的以读取真实五档盘口。');
  const [refreshingWatchlist, setRefreshingWatchlist] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [marketMeta, setMarketMeta] = useState<{ observedAt: string; fetchedAt: string; cacheStatus: string; freshness: string } | null>(null);
  const [notice, setNotice] = useState('正在连接行情与交易服务…');
  const requests = useRequestScope();
  const instrumentSearchRequestId = useRef(0);
  const selectedInstrumentKeyRef = useRef<string | null>(null);
  const barsSelectionRef = useRef<string | null>(null);
  const accountSelectionRef = useRef<string | null>(null);

  const source = providers.find((provider) => provider.provider_id === sourceId) ?? null;
  const activeConnection = connections.find((connection) => connection.connection_id === connectionId) ?? null;
  const activeAccount = accountsConnectionId === connectionId ? accounts.find((account) => account.account_binding_id === accountBindingId) ?? null : null;
  const accountKey = activeAccount ? `${connectionId}:${accountBindingId}` : null;
  accountSelectionRef.current = accountKey;
  const activeOrders = ordersKey === accountKey ? orders : [];
  const availableTimeframes = useMemo(() => supportedTimeframes(selected), [selected]);
  const selectedInstrumentKey = selected ? terminalInstrumentKey(selected) : null;
  const activeBarsKey = selected ? terminalBarsKey(selected, timeframe) : null;
  barsSelectionRef.current = activeBarsKey;
  const activeBars = barsKey === activeBarsKey ? bars : [];
  const activeMarketMeta = barsKey === activeBarsKey ? marketMeta : null;
  const activeOrderBook = orderBookKey === selectedInstrumentKey ? orderBook : null;
  const latestBar = activeBars.at(-1) ?? null;
  const previousBar = activeBars.at(-2) ?? null;
  const lastPrice = asNumber(latestBar?.close);
  const change = lastPrice !== null && previousBar ? (lastPrice - Number(previousBar.close)) / Number(previousBar.close) * 100 : null;
  const stopLossValue = asNumber(stopLoss);
  const quantityValue = asNumber(quantity) ?? 0;
  const risk = lastPrice !== null && stopLossValue !== null ? Math.abs(lastPrice - stopLossValue) * quantityValue : null;
  const selectedSessionOpen = selected ? getRealtimePollingState({
    providerId: selected.provider.provider_id,
    assetClass: selected.instrument.asset_class,
    venueId: selected.instrument.venue_id,
  }).isTradingSession : false;
  const liveSession = selectedSessionOpen && activeMarketMeta?.freshness === 'FRESH';

  const loadOrders = useCallback(async (nextConnectionId: string, nextAccountBindingId: string) => {
    const key = `${nextConnectionId}:${nextAccountBindingId}`;
    if (accountSelectionRef.current !== key) return;
    const request = requests.begin('orders');
    try {
      const result = await listTradingOrders(nextConnectionId, nextAccountBindingId, request.signal);
      if (!request.current() || accountSelectionRef.current !== key) return;
      setOrders(result.orders); setOrdersKey(key);
    } catch (error) {
      if (request.current() && accountSelectionRef.current === key) setNotice(errorMessage(error));
    } finally { request.finish(); }
  }, [requests]);

  const loadBars = useCallback(async (target: TerminalInstrument, nextTimeframe: CanonicalTimeframe, refresh = false, signal?: AbortSignal) => {
    const dataKey = terminalBarsKey(target, nextTimeframe);
    if (barsSelectionRef.current !== dataKey) return;
    const request = requests.begin('bars', signal);
    const isCurrentTarget = () => request.current() && barsSelectionRef.current === dataKey;
    setLoadingBars(true);
    try {
      let result = await getMarketBars(target.provider.provider_id, target.instrument.instrument_id, nextTimeframe, {
        cachePolicy: refresh ? 'REFRESH' : 'CACHE_FIRST',
        signal: request.signal,
      });
      for (let attempt = 0; isCurrentTarget() && isMarketCollectionPending(result) && attempt < 10; attempt++) {
        setNotice(result.message);
        await requestDelay(Math.max(500, result.retry_after_ms) + attempt * 180, request.signal);
        result = await getMarketBars(target.provider.provider_id, target.instrument.instrument_id, nextTimeframe,
          { cachePolicy: 'CACHE_ONLY', signal: request.signal });
      }
      if (!isCurrentTarget()) return;
      if (isMarketCollectionPending(result)) {
        setNotice(result.message);
        return;
      }
      setBars(result.bars);
      setBarsKey(dataKey);
      setMarketMeta({
        observedAt: result.observed_at,
        fetchedAt: result.fetched_at,
        cacheStatus: result.cache_status,
        freshness: result.freshness,
      });
      if (!refresh) setNotice(`已读取 ${result.bars.length} 根规范 K 线 · ${providerLabel(target.provider)} · ${result.cache_status}`);
    } catch (error) {
      if (!isCurrentTarget()) return;
      setBars([]);
      setBarsKey(null);
      setMarketMeta(null);
      setNotice(errorMessage(error));
      return false;
    } finally {
      if (request.finish() && barsSelectionRef.current === dataKey) setLoadingBars(false);
    }
  }, [requests]);

  const loadOrderBook = useCallback(async (target: TerminalInstrument, signal?: AbortSignal) => {
    const targetKey = terminalInstrumentKey(target);
    if (selectedInstrumentKeyRef.current !== targetKey) return;
    const request = requests.begin('book', signal);
    const isCurrentTarget = () => request.current() && selectedInstrumentKeyRef.current === targetKey;
    if (!target.provider.supported_data_kinds.includes('ORDER_BOOK')) {
      if (!isCurrentTarget()) return;
      setOrderBook(null);
      setOrderBookKey(null);
      setLoadingOrderBook(false);
      setOrderBookMessage('当前数据源暂未接入盘口；A 股东方财富公开行情已支持五档。');
      request.finish();
      return;
    }
    setLoadingOrderBook(true);
    try {
      let result = await getMarketOrderBook(
        target.provider.provider_id,
        target.instrument.instrument_id,
        request.signal,
      );
      for (let attempt = 0; isCurrentTarget() && isMarketCollectionPending(result) && attempt < 10; attempt++) {
        await requestDelay(Math.max(500, result.retry_after_ms) + attempt * 180, request.signal);
        result = await getMarketOrderBook(target.provider.provider_id, target.instrument.instrument_id, request.signal, true);
      }
      if (!isCurrentTarget()) return;
      if (isMarketCollectionPending(result)) {
        setOrderBookMessage(result.message);
        return;
      }
      setOrderBook(result);
      setOrderBookKey(targetKey);
      setOrderBookMessage(
        result.snapshot_status === 'LAST_VALID_SNAPSHOT'
          ? `当前展示最近有效盘口快照（${timestampLabel(result.observed_at)}）。`
          : result.bids.length || result.asks.length
          ? '公开 L1 五档盘口 · 仅供行情展示，不可作为执行报价。'
          : '当前未返回盘口档位，通常发生在非交易时段、停牌或公共源延迟时。',
      );
    } catch (error) {
      if (!isCurrentTarget()) return;
      setOrderBook(null);
      setOrderBookKey(null);
      setOrderBookMessage(errorMessage(error));
      return false;
    } finally {
      if (request.finish() && selectedInstrumentKeyRef.current === targetKey) setLoadingOrderBook(false);
    }
  }, [requests]);

  const activateInstrument = useCallback((target: TerminalInstrument) => {
    requests.cancel('bars'); requests.cancel('book');
    selectedInstrumentKeyRef.current = terminalInstrumentKey(target);
    setSelected(target);
    setBars([]);
    setBarsKey(null);
    setMarketMeta(null);
    setOrderBook(null);
    setOrderBookKey(null);
    setLoadingBars(true);
    if (target.provider.supported_data_kinds.includes('ORDER_BOOK')) {
      setLoadingOrderBook(true);
      setOrderBookMessage('正在读取服务端缓存盘口…');
    } else {
      setLoadingOrderBook(false);
      setOrderBookMessage('当前数据源暂未接入盘口；A 股东方财富公开行情已支持五档。');
    }
  }, [requests]);

  const refreshWatchlist = useCallback(async (manual = false, signal?: AbortSignal) => {
    const request = requests.begin('watchlist', signal);
    setRefreshingWatchlist(true);
    try {
      const result = await listWatchlistItems(request.signal);
      if (!request.current()) return;
      setWatchlist(result.items);
      if (manual) setNotice('Market Watch 已刷新为服务端最新行情快照。');
    } catch {
      // Keep the last verified server response visible if a public quote source is transiently unavailable.
      if (request.current() && manual) setNotice('Market Watch 刷新失败；保留最后一次服务端验证的快照。');
      return false;
    } finally {
      if (request.finish()) setRefreshingWatchlist(false);
    }
  }, [requests]);

  useEffect(() => {
    const request = requests.begin('bootstrap');
    void (async () => {
      try {
        const [providerResult, watchlistResult, connectionResult] = await Promise.all([
          listMarketProviders(request.signal), listWatchlistItems(request.signal), listTradingConnections(request.signal),
        ]);
        if (!request.current()) return;
        const enabled = providerResult.providers.filter((provider) => provider.status === 'ENABLED');
        const initialSource = enabled.find((provider) => provider.provider_id === 'tencent_cn_public')
          ?? enabled.find((provider) => provider.provider_id === 'eastmoney_public') ?? enabled[0];
        setProviders(enabled);
        setWatchlist(watchlistResult.items);
        setConnections(connectionResult.connections);
        if (!initialSource) {
          setNotice('没有可用的市场数据源。');
          return;
        }
        setSourceId(initialSource.provider_id);
        setNotice('已连接数据源。请搜索标的或从自选资产中选择品种。');
      } catch (error) {
        if (request.current()) setNotice(errorMessage(error));
      } finally {
        if (request.current()) setLoading(false);
        request.finish();
      }
    })();
    return () => requests.cancel('bootstrap');
  }, [requests]);

  useEffect(() => {
    const request = requests.begin('accounts');
    setAccounts([]);
    setAccountsConnectionId('');
    setAccountBindingId('');
    setOrders([]);
    if (!connectionId) { request.finish(); return () => requests.cancel('accounts'); }
    void (async () => {
      try {
        const result = await listTradingConnectionAccounts(connectionId, request.signal);
        if (request.current()) { setAccounts(result.accounts); setAccountsConnectionId(connectionId); }
      } catch (error) {
        if (request.current()) setNotice(errorMessage(error));
      } finally { request.finish(); }
    })();
    return () => requests.cancel('accounts');
  }, [connectionId, requests]);

  useEffect(() => {
    requests.cancel('submit'); setSubmitting(false);
    if (!accountKey) {
      requests.cancel('orders'); setOrders([]); setOrdersKey(null);
      return;
    }
    void loadOrders(connectionId, accountBindingId);
    return () => requests.cancel('orders');
  }, [accountKey, accountBindingId, connectionId, loadOrders, requests]);

  useEffect(() => {
    if (!selected) { requests.cancel('bars'); setLoadingBars(false); return; }
    const nextTimeframe = availableTimeframes.includes(timeframe) ? timeframe : availableTimeframes[0] ?? '1d';
    if (nextTimeframe !== timeframe) {
      setTimeframe(nextTimeframe);
      return;
    }
    void loadBars(selected, nextTimeframe);
    return () => requests.cancel('bars');
  }, [availableTimeframes, loadBars, selected, timeframe, requests]);

  useEffect(() => {
    if (!selected) {
      requests.cancel('book');
      setOrderBook(null);
      setOrderBookKey(null);
      setLoadingOrderBook(false);
      setOrderBookMessage('请选择 A 股标的以读取真实五档盘口。');
      return;
    }
    void loadOrderBook(selected);
    return () => requests.cancel('book');
  }, [loadOrderBook, selected, requests]);

  useSerialPolling(activeBarsKey, async (signal) => {
    if (!selected) return;
    const results = await Promise.all([
      requests.pending('bars') ? undefined : loadBars(selected, timeframe, true, signal),
      requests.pending('book') ? undefined : loadOrderBook(selected, signal),
    ]);
    return results.every((result) => result !== false);
  }, () => selected && getRealtimePollingState({ providerId: selected.provider.provider_id,
    assetClass: selected.instrument.asset_class, venueId: selected.instrument.venue_id }).isTradingSession
    ? LIVE_MARKET_POLL_INTERVAL_MS : IDLE_MARKET_POLL_INTERVAL_MS);

  const marketWatch = useMemo(() => {
    const entries: Array<{ target: TerminalInstrument; last: number | null; changePercent: number | null; observedAt: string | null; quoteProvider?: string }> = [];
    watchlist.forEach((item) => {
      const isChinaEquity = item.asset_class === 'EQUITY' && item.venue_id.startsWith('CN.');
      const provider = source && isChinaEquity && ['tencent_cn_public', 'eastmoney_public'].includes(source.provider_id)
        ? source : providers.find((candidate) => candidate.provider_id === item.provider_id);
      if (!provider) return;
      const isSelected = selected?.instrument.instrument_id === item.instrument_id
        && selected.provider.provider_id === provider.provider_id;
      entries.push({
        target: watchlistTarget(item, provider),
        quoteProvider: item.quote?.last ? item.quote.provider_id : provider.provider_id,
        last: isSelected ? asNumber(item.quote?.last) ?? lastPrice : asNumber(item.quote?.last),
        changePercent: isSelected ? asNumber(item.quote?.change_percent) ?? change : asNumber(item.quote?.change_percent),
        observedAt: isSelected ? item.quote?.observed_at ?? activeMarketMeta?.observedAt ?? null : item.quote?.observed_at ?? null,
      });
    });
    const selectedIsInWatchlist = entries.some((entry) => (
      entry.target.instrument.instrument_id === selected?.instrument.instrument_id
      && entry.target.provider.provider_id === selected?.provider.provider_id
    ));
    if (selected && !selectedIsInWatchlist) entries.push({
      target: selected,
      last: lastPrice,
      changePercent: change,
      observedAt: activeMarketMeta?.observedAt ?? null,
    });
    return entries;
  }, [activeMarketMeta?.observedAt, change, lastPrice, providers, selected, source, watchlist]);

  const marketWatchSessionOpen = useMemo(() => marketWatch.some(({ target }) => getRealtimePollingState({
    providerId: target.provider.provider_id,
    assetClass: target.instrument.asset_class,
    venueId: target.instrument.venue_id,
  }).isTradingSession), [marketWatch]);

  useSerialPolling(loading ? null : 'terminal-watchlist', async (signal) => {
    if (!requests.pending('watchlist')) return refreshWatchlist(false, signal);
  }, () => marketWatchSessionOpen ? LIVE_MARKET_POLL_INTERVAL_MS : IDLE_MARKET_POLL_INTERVAL_MS);

  const selectMarketWatch = (target: TerminalInstrument) => {
    instrumentSearchRequestId.current += 1;
    setSourceId(target.provider.provider_id);
    if (target.instrument.venue_id === 'CN.BSE' && target.provider.provider_id === 'tencent_cn_public') setTimeframe('1d');
    activateInstrument(target);
    setQuery(target.instrument.symbol);
    setStopLoss('');
    setTakeProfit('');
    setLimitPrice('');
    setNotice(`已切换至 ${formatInstrumentSymbol(target.instrument.symbol, target.instrument.venue_id)}；正在读取真实行情。`);
  };

  const changeSource = (nextProviderId: string) => {
    requests.cancel('bars'); requests.cancel('book');
    instrumentSearchRequestId.current += 1;
    selectedInstrumentKeyRef.current = null;
    setSourceId(nextProviderId);
    setSelected(null);
    setBars([]);
    setBarsKey(null);
    setMarketMeta(null);
    setOrderBook(null);
    setOrderBookKey(null);
    setLoadingBars(false);
    setLoadingOrderBook(false);
    setOrderBookMessage('请选择当前数据源下的标的。');
    setStopLoss('');
    setTakeProfit('');
    setLimitPrice('');
    setNotice('数据源已切换。请在该来源内搜索标的后再创建订单。');
  };

  const adjustQuantity = (delta: number) => setQuantity((value) => String(Math.max(0.0001, (asNumber(value) ?? 0) + delta)));

  const submitOrder = async (nextSide: 'BUY' | 'SELL') => {
    setSide(nextSide);
    if (!selected || !activeConnection || !activeAccount) {
      setNotice('请先选择已启用的交易连接与账户，再创建订单。');
      return;
    }
    if (lastPrice === null) {
      setNotice('当前没有可用的真实行情快照，不能创建订单。');
      return;
    }
    const key = accountKey;
    const request = requests.begin('submit');
    setSubmitting(true);
    try {
      const result = await submitTradingOrder({
        connection_id: activeConnection.connection_id,
        account_binding_id: activeAccount.account_binding_id,
        provider_id: selected.provider.provider_id,
        instrument_id: selected.instrument.instrument_id,
        asset_class: selected.instrument.asset_class,
        side: nextSide,
        order_type: orderType,
        quantity,
        limit_price: orderType === 'LIMIT' ? limitPrice || null : null,
        stop_loss_price: stopLoss || null,
        take_profit_price: takeProfit || null,
        time_in_force: 'DAY',
        quote_timeframe: timeframe,
      }, request.signal);
      if (!request.current() || accountSelectionRef.current !== key) return;
      requests.cancel('orders');
      setOrders((current) => [result.order, ...(ordersKey === key ? current : []).filter((order) => order.order_id !== result.order.order_id)]);
      setOrdersKey(key);
      setTab('orders');
      setNotice(`${result.order.status} · 已使用服务器行情 ${result.order.quote.price} 创建订单 ${result.order.order_id.slice(0, 8)}。`);
    } catch (error) {
      if (request.current() && accountSelectionRef.current === key) setNotice(errorMessage(error));
    } finally {
      if (request.current()) setSubmitting(false);
      request.finish();
    }
  };

  const quoteClass = change !== null && change < 0 ? 'is-negative' : 'is-up';

  return <section className="terminal-page">
    <div className="execution-heading">
      <header className="route-title"><h2>交易终端</h2></header>
      <PAWorkflowPanel compact />
    </div>
    <div className="terminal-toolbar">
      <div className="terminal-toolbar__group terminal-toolbar__group--search">
        <MarketInstrumentAutocomplete
          provider={source}
          value={query}
          onChange={setQuery}
          onSelect={(instrument) => {
            if (!source) return;
            instrumentSearchRequestId.current += 1;
            activateInstrument({ provider: source, instrument });
            setStopLoss('');
            setTakeProfit('');
            setLimitPrice('');
            setNotice(`已切换至 ${formatInstrumentSymbol(instrument.symbol, instrument.venue_id)}；正在读取真实行情。`);
          }}
          placeholder="输入代码、名称或规范标的 ID"
          ariaLabel="搜索交易标的"
          disabled={loading}
          className="terminal-instrument-picker"
        />
        <label className="terminal-source-control"><Database size={14} /><select value={sourceId} disabled={loading} onChange={(event) => changeSource(event.target.value)} aria-label="选择市场数据源">{providers.map((provider) => <option key={provider.provider_id} value={provider.provider_id}>{providerLabel(provider)}</option>)}</select></label>
      </div>
      <div className="terminal-toolbar__group"><span className="terminal-toolbar__hint">点击图表后可滚轮缩放，按 Esc 退出</span><button type="button" className="terminal-icon-button" onClick={() => selected && void loadBars(selected, timeframe, true)} disabled={!selected || loadingBars} aria-label="刷新当前行情"><RefreshCw size={15} className={loadingBars ? 'is-spinning' : ''} /></button></div>
    </div>
    <div className="terminal-grid">
      <aside className="terminal-panel terminal-watchlist"><div className="terminal-panel__title"><span>Market Watch</span><span className={`terminal-market-state${marketWatchSessionOpen ? ' is-open' : ''}`} title="交易所时段状态，仅作只读显示">{marketWatchSessionOpen ? 'OPEN' : 'CLOSED'}</span></div><div className="terminal-watchlist__columns"><span>品种</span><span>最新</span><span>涨跌</span></div><div className="terminal-symbol-list" role="region" aria-label="终端自选标的" tabIndex={0}>{marketWatch.length ? marketWatch.map(({ target, last, changePercent, observedAt, quoteProvider }) => <button key={`${target.provider.provider_id}:${target.instrument.instrument_id}`} type="button" className={`terminal-symbol${target.instrument.instrument_id === selected?.instrument.instrument_id && target.provider.provider_id === selected?.provider.provider_id ? ' is-selected' : ''}${changePercent !== null && changePercent < 0 ? ' is-negative' : ''}`} onClick={() => selectMarketWatch(target)}><span><strong>{formatInstrumentSymbol(target.instrument.symbol, target.instrument.venue_id)}</strong><small>{target.instrument.display_name}{quoteProvider === 'tencent_cn_public' ? ' · 腾讯' : quoteProvider === 'eastmoney_public' ? ' · 东财' : ''} · {observedAt ? timestampLabel(observedAt) : '数据源未提供即时报价'}</small></span><span>{formatPrice(last)}</span><span>{changePercent === null ? '—' : `${changePercent >= 0 ? '+' : ''}${changePercent.toFixed(2)}%`}</span></button>) : <p className="terminal-watchlist__empty">搜索标的或在自选页添加品种后，会显示服务端行情快照。</p>}</div><div className="terminal-watchlist__footer"><ShieldCheck size={14} /> {marketWatchSessionOpen ? '交易时段按数据源节流刷新；时间为服务端观测时间' : '非交易时段保留最后服务端快照'}</div></aside>
      <main className="terminal-chart-panel"><div className="terminal-chart-panel__header"><div><strong>{selected ? selected.instrument.display_name : '请选择交易标的'}</strong><span>{selected ? `${formatInstrumentSymbol(selected.instrument.symbol, selected.instrument.venue_id)} · ${selected.instrument.venue_id} · ${providerLabel(selected.provider)}` : '等待市场数据连接'}</span></div><div className="terminal-timeframes">{availableTimeframes.map((item) => <button key={item} type="button" className={timeframe === item ? 'is-active' : ''} onClick={() => setTimeframe(item)}>{item}</button>)}</div></div><div className="terminal-quote-strip"><span>O <strong>{formatPrice(asNumber(latestBar?.open))}</strong></span><span>H <strong>{formatPrice(asNumber(latestBar?.high))}</strong></span><span>L <strong>{formatPrice(asNumber(latestBar?.low))}</strong></span><span>C <strong>{formatPrice(lastPrice)}</strong></span><span className={quoteClass}>{change === null ? '—' : `${change >= 0 ? '+' : ''}${change.toFixed(2)}%`}</span></div>{activeBars.length && selected ? <InteractiveCandlestickChart bars={activeBars} name={selected.instrument.display_name} symbol={formatInstrumentSymbol(selected.instrument.symbol, selected.instrument.venue_id)} timeframe={timeframe} quoteCurrency={selected.instrument.quote_currency} /> : <div className="terminal-chart-empty">{loadingBars ? <><LoaderCircle className="is-spinning" size={19} /> 正在读取服务端 K 线…</> : <><TriangleAlert size={19} /> {notice}</>}</div>}<div className="terminal-chart-panel__footer"><span>K 线与成交量来自服务端行情</span><span><i className="is-stop" /> 止损字段可空；提交时由后端重新取价并校验</span><span>服务端观测 {activeMarketMeta ? timestampLabel(activeMarketMeta.observedAt) : '—'} · {activeMarketMeta ? `${activeMarketMeta.freshness} / ${activeMarketMeta.cacheStatus}` : '未获取'}</span></div></main>
      <aside className="terminal-panel terminal-ticket"><div className="terminal-panel__title"><span>Order ticket</span><span className={`status-chip${!activeConnection ? '' : activeConnection.execution_mode === 'PAPER' ? ' status-chip--warning' : ' status-chip--success'}`}>{activeConnection?.execution_mode ?? '未选择连接'}</span></div>
        <div className="terminal-ticket__editor" role="region" aria-label="委托参数" tabIndex={0}>
          <label className="terminal-field"><span>交易连接 <small>必须明确选择</small></span><select value={connectionId} onChange={(event) => setConnectionId(event.target.value)} aria-label="选择交易连接"><option value="">选择交易连接</option>{connections.map((connection) => <option key={connection.connection_id} value={connection.connection_id} disabled={connection.state !== 'ENABLED'}>{connection.display_name} · {connection.execution_mode} · {connection.state}</option>)}</select></label>
          <label className="terminal-field"><span>交易账户 <small>连接下的账户绑定</small></span><select value={accountBindingId} onChange={(event) => setAccountBindingId(event.target.value)} disabled={!connectionId} aria-label="选择交易账户"><option value="">选择交易账户</option>{accounts.map((account) => <option key={account.account_binding_id} value={account.account_binding_id} disabled={account.state !== 'ENABLED'}>{account.account_alias} · {account.state}</option>)}</select></label>
          <div className="terminal-ticket__symbol"><strong>{selected ? formatInstrumentSymbol(selected.instrument.symbol, selected.instrument.venue_id) : '—'}</strong><label className="terminal-symbol-switch"><select value={orderType} onChange={(event) => setOrderType(event.target.value as 'MARKET' | 'LIMIT')} aria-label="选择订单类型"><option value="MARKET">市价</option><option value="LIMIT">限价</option></select><ChevronDown size={14} /></label></div>
          <div className="terminal-ticket__quote"><span>服务器参考价 <strong>{formatPrice(lastPrice)}</strong></span><span>行情状态 <strong>{liveSession ? '实时' : '缓存'}</strong></span></div>
          <OrderBookPanel snapshot={activeOrderBook} loading={loadingOrderBook} message={orderBookMessage} />
          <label className={`terminal-field${orderType === 'MARKET' ? ' terminal-field--quantity' : ''}`}><span>数量（{selected?.instrument.volume_unit ?? '单位'}）</span><div className="terminal-stepper"><button type="button" onClick={() => adjustQuantity(-1)} aria-label="减少数量"><Minus size={14} /></button><input value={quantity} onChange={(event) => setQuantity(event.target.value)} inputMode="decimal" aria-label="订单数量" /><button type="button" onClick={() => adjustQuantity(1)} aria-label="增加数量"><Plus size={14} /></button></div></label>
          {orderType === 'LIMIT' && <label className="terminal-field"><span>限价 <b>必填</b></span><input value={limitPrice} onChange={(event) => setLimitPrice(event.target.value)} inputMode="decimal" aria-label="限价" /></label>}
          <label className="terminal-field"><span>止损价格 <small>字段必传 · 可为空</small></span><input value={stopLoss} onChange={(event) => setStopLoss(event.target.value)} inputMode="decimal" aria-label="止损价格" /></label>
          <label className="terminal-field"><span>止盈价格 <small>可选</small></span><input value={takeProfit} onChange={(event) => setTakeProfit(event.target.value)} inputMode="decimal" aria-label="止盈价格" /></label>
          <div className="terminal-risk"><span>按服务器参考价估算的止损风险</span><strong>{risk === null ? '未设置止损' : formatPrice(risk)}</strong><small>{activeConnection?.execution_mode === 'PAPER' ? 'Paper Broker 会在后端重新取价与校验。' : '创建前会经统一 Adapter 工厂和服务器行情校验。'}</small></div>
        </div>
        <p className="terminal-ticket__disclaimer">{selected && !selected.provider.data_use?.allowed_uses.includes('ORDER_INTENT') ? '当前来源仅供观察和研究，未获 Paper 订单授权。' : '订单创建时将再次核对当前数据用途授权。'}</p>
        <div className="terminal-ticket__actions"><button type="button" className="terminal-order terminal-order--sell" data-tone="stop" disabled={submitting || !selected?.provider.data_use?.allowed_uses.includes('ORDER_INTENT') || !lastPrice || !activeConnection || !activeAccount} onClick={() => void submitOrder('SELL')}>{submitting && side === 'SELL' ? <LoaderCircle className="is-spinning" size={16} /> : <ArrowDown size={16} />} SELL</button><button type="button" className="terminal-order terminal-order--buy" data-tone="start" disabled={submitting || !selected?.provider.data_use?.allowed_uses.includes('ORDER_INTENT') || !lastPrice || !activeConnection || !activeAccount} onClick={() => void submitOrder('BUY')}>{submitting && side === 'BUY' ? <LoaderCircle className="is-spinning" size={16} /> : <ArrowUp size={16} />} BUY</button></div>
        <p className="terminal-ticket__disclaimer"><X size={13} /> {activeConnection?.execution_mode === 'PAPER' ? '已接入 Local Paper Broker；不会发送到外部券商。' : activeConnection ? '外部连接尚未启用，只有 ENABLED 连接可受理订单。' : '先选择明确的交易连接与账户；不会自动选择券商。'}</p>
      </aside>
    </div>
    <section className="terminal-dock"><div className="terminal-dock__tabs"><button type="button" className={tab === 'orders' ? 'is-active' : ''} onClick={() => setTab('orders')}>订单<span>{activeOrders.length}</span></button><button type="button" className={tab === 'events' ? 'is-active' : ''} onClick={() => setTab('events')}>事件<span>{activeOrders.length}</span></button></div><div className="terminal-dock__notice"><Check size={14} /> {notice}</div><div className="terminal-table-wrap" role="region" aria-label={tab === 'orders' ? '订单列表' : '订单事件'} tabIndex={0}>{tab === 'orders' ? <table className="terminal-table"><thead><tr><th>订单</th><th>标的</th><th>方向</th><th>类型</th><th>数量</th><th>服务器参考价</th><th>止损 / 止盈</th><th>状态</th></tr></thead><tbody>{activeOrders.length ? activeOrders.map((order) => <tr key={order.order_id}><td title={order.order_id}>{order.order_id.slice(0, 8)}</td><td>{order.instrument_id}</td><td className={order.side === 'BUY' ? 'is-positive' : 'is-negative'}>{order.side}</td><td>{order.order_type}</td><td>{order.quantity}</td><td>{order.quote.price}</td><td>{order.stop_loss_price ?? '—'} / {order.take_profit_price ?? '—'}</td><td><span className="terminal-state">{order.status}</span></td></tr>) : <tr><td colSpan={8} className="terminal-table__empty">尚无已受理订单。提交后会由后端 Broker Adapter 返回结果。</td></tr>}</tbody></table> : <table className="terminal-table"><thead><tr><th>时间</th><th>事件</th><th>订单</th><th>行情来源</th><th>行情快照</th><th>说明</th><th>状态</th></tr></thead><tbody>{activeOrders.length ? activeOrders.map((order) => <tr key={`event-${order.order_id}`}><td>{timestampLabel(order.submitted_at)}</td><td>trading.order.accepted</td><td>{order.order_id.slice(0, 8)}</td><td>{order.quote.provider_id}</td><td>{order.quote.source_hash}</td><td>{order.message}</td><td><span className="terminal-state">{order.status}</span></td></tr>) : <tr><td colSpan={7} className="terminal-table__empty">暂无后端交易事件。</td></tr>}</tbody></table>}</div></section>
  </section>;
}
