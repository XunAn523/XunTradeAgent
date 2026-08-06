import { useCallback, useEffect, useMemo, useState } from 'react';
import { ArrowDown, ArrowUp, Check, ChevronDown, Crosshair, Database, LoaderCircle, Minus, Plus, RefreshCw, Search, Settings2, ShieldCheck, SlidersHorizontal, TriangleAlert, X, ZoomIn, ZoomOut } from 'lucide-react';
import {
  type CanonicalMarketBar,
  type CanonicalTimeframe,
  type CatalogInstrument,
  type MarketProvider,
  type WatchlistItem,
  getMarketBars,
  listMarketProviders,
  listWatchlistItems,
  searchMarketInstruments,
} from '../services/marketApi';
import {
  type BrokerCapability,
  type TradingOrder,
  TradingApiError,
  listTradingBrokers,
  listTradingOrders,
  submitTradingOrder,
} from '../services/tradingApi';
import { getRealtimePollingState, IDLE_MARKET_POLL_INTERVAL_MS, LIVE_MARKET_POLL_INTERVAL_MS } from '../features/market-canvas/tradingSession';
import { formatInstrumentSymbol } from '../features/market-canvas/instrumentDisplay';
import './pages.css';

const timeframeOptions: CanonicalTimeframe[] = ['1m', '5m', '15m', '30m', '1h', '4h', '1d', '1month'];

type TerminalInstrument = { provider: MarketProvider; instrument: CatalogInstrument };
type TerminalTab = 'orders' | 'events';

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

function providerLabel(provider: MarketProvider | undefined) {
  if (!provider) return '未连接数据源';
  if (provider.provider_id === 'eastmoney_public') return '东方财富 · A 股';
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

  return <svg className="terminal-chart" viewBox={`0 0 ${width} ${height}`} role="img" aria-label={`${symbol} 实时 K 线图`}>
    {[0, .2, .4, .6, .8, 1].map((fraction) => <line key={fraction} x1={pad.left} x2={width - pad.right} y1={pad.top + usableHeight * fraction} y2={pad.top + usableHeight * fraction} className="terminal-chart__grid" />)}
    {[0, .25, .5, .75, 1].map((fraction) => <text key={fraction} x={width - pad.right + 9} y={pad.top + usableHeight * fraction + 4} className="terminal-chart__axis">{(max - range * fraction).toFixed(latestPrecision)}</text>)}
    {visible.map((bar, index) => {
      const candleX = pad.left + step * index + step / 2;
      const up = bar.close >= bar.open;
      const color = up ? '#0fedbe' : '#ff383c';
      const top = y(Math.max(bar.open, bar.close));
      const bottom = y(Math.min(bar.open, bar.close));
      return <g key={`${bar.openTime}-${index}`}><line x1={candleX} x2={candleX} y1={y(bar.high)} y2={y(bar.low)} stroke={color} strokeWidth="1.4" /><rect x={candleX - Math.max(2.5, step * .25)} y={top} width={Math.max(4, step * .5)} height={Math.max(2, bottom - top)} fill={color} /></g>;
    })}
    <polyline points={maPoints} fill="none" stroke="#7f9bca" strokeWidth="2" strokeLinejoin="round" />
    <line x1={pad.left} x2={width - pad.right} y1={y(latest)} y2={y(latest)} className="terminal-chart__quote-line" />
    <rect x={width - pad.right + 4} y={y(latest) - 11} width="62" height="21" className="terminal-chart__quote-box" /><text x={width - pad.right + 35} y={y(latest) + 4} textAnchor="middle" className="terminal-chart__quote-text">{latest.toFixed(latestPrecision)}</text>
    {stopLoss !== null && <><line x1={pad.left} x2={width - pad.right} y1={y(stopLoss)} y2={y(stopLoss)} className="terminal-chart__stop-line" /><text x={pad.left + 8} y={y(stopLoss) - 7} className="terminal-chart__stop-text">SL · {formatPrice(stopLoss)}</text></>}
    {crosshair && <g className="terminal-chart__crosshair"><line x1={width * .56} x2={width * .56} y1={pad.top} y2={height - pad.bottom} /><line x1={pad.left} x2={width - pad.right} y1={height * .46} y2={height * .46} /><circle cx={width * .56} cy={height * .46} r="4" /></g>}
    <text x={pad.left} y={height - 12} className="terminal-chart__axis">{dateLabel(visible[0]?.openTime)}</text><text x={width * .48} y={height - 12} textAnchor="middle" className="terminal-chart__axis">{dateLabel(visible[Math.floor(visible.length / 2)]?.openTime)}</text><text x={width - pad.right} y={height - 12} textAnchor="end" className="terminal-chart__axis">{dateLabel(visible.at(-1)?.openTime)}</text>
  </svg>;
}

export default function TradingTerminalPage() {
  const [providers, setProviders] = useState<MarketProvider[]>([]);
  const [watchlist, setWatchlist] = useState<WatchlistItem[]>([]);
  const [brokers, setBrokers] = useState<BrokerCapability[]>([]);
  const [orders, setOrders] = useState<TradingOrder[]>([]);
  const [sourceId, setSourceId] = useState('');
  const [selected, setSelected] = useState<TerminalInstrument | null>(null);
  const [bars, setBars] = useState<CanonicalMarketBar[]>([]);
  const [query, setQuery] = useState('600519');
  const [timeframe, setTimeframe] = useState<CanonicalTimeframe>('1m');
  const [quantity, setQuantity] = useState('100');
  const [stopLoss, setStopLoss] = useState('');
  const [takeProfit, setTakeProfit] = useState('');
  const [side, setSide] = useState<'BUY' | 'SELL'>('BUY');
  const [orderType, setOrderType] = useState<'MARKET' | 'LIMIT'>('MARKET');
  const [limitPrice, setLimitPrice] = useState('');
  const [tab, setTab] = useState<TerminalTab>('orders');
  const [chartZoom, setChartZoom] = useState(1);
  const [crosshair, setCrosshair] = useState(false);
  const [loading, setLoading] = useState(true);
  const [loadingBars, setLoadingBars] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [liveSession, setLiveSession] = useState(false);
  const [notice, setNotice] = useState('正在连接行情与交易服务…');

  const source = providers.find((provider) => provider.provider_id === sourceId) ?? null;
  const activeBroker = brokers.find((broker) => broker.status === 'ENABLED') ?? null;
  const availableTimeframes = useMemo(() => supportedTimeframes(selected), [selected]);
  const latestBar = bars.at(-1) ?? null;
  const previousBar = bars.at(-2) ?? null;
  const lastPrice = asNumber(latestBar?.close);
  const change = lastPrice !== null && previousBar ? (lastPrice - Number(previousBar.close)) / Number(previousBar.close) * 100 : null;
  const stopLossValue = asNumber(stopLoss);
  const quantityValue = asNumber(quantity) ?? 0;
  const risk = lastPrice !== null && stopLossValue !== null ? Math.abs(lastPrice - stopLossValue) * quantityValue : null;

  const loadOrders = useCallback(async (brokerId: string) => {
    const result = await listTradingOrders(brokerId);
    setOrders(result.orders);
  }, []);

  const loadBars = useCallback(async (target: TerminalInstrument, nextTimeframe: CanonicalTimeframe, refresh = false) => {
    setLoadingBars(true);
    try {
      const result = await getMarketBars(target.provider.provider_id, target.instrument.instrument_id, nextTimeframe, {
        cachePolicy: refresh ? 'REFRESH' : 'CACHE_FIRST',
      });
      setBars(result.bars);
      if (!refresh) setNotice(`已读取 ${result.bars.length} 根规范 K 线 · ${providerLabel(target.provider)} · ${result.cache_status}`);
    } catch (error) {
      setBars([]);
      setNotice(errorMessage(error));
    } finally {
      setLoadingBars(false);
    }
  }, []);

  const refreshWatchlist = useCallback(async () => {
    try {
      const result = await listWatchlistItems();
      setWatchlist(result.items);
    } catch {
      // Keep the last verified server response visible if a public quote source is transiently unavailable.
    }
  }, []);

  useEffect(() => {
    let active = true;
    void (async () => {
      try {
        const [providerResult, watchlistResult, brokerResult] = await Promise.all([
          listMarketProviders(), listWatchlistItems(), listTradingBrokers(),
        ]);
        if (!active) return;
        const enabled = providerResult.providers.filter((provider) => provider.status === 'ENABLED');
        const initialSource = enabled.find((provider) => provider.provider_id === 'eastmoney_public') ?? enabled[0];
        setProviders(enabled);
        setWatchlist(watchlistResult.items);
        setBrokers(brokerResult.brokers);
        if (!initialSource) {
          setNotice('没有可用的市场数据源。');
          return;
        }
        setSourceId(initialSource.provider_id);
        const instruments = await searchMarketInstruments(initialSource.provider_id, '600519');
        if (!active) return;
        const initialInstrument = instruments.instruments[0];
        if (!initialInstrument) {
          setNotice('已连接数据源，但未找到默认标的；请输入代码搜索。');
          return;
        }
        const target = { provider: initialSource, instrument: initialInstrument };
        setSelected(target);
        const initialTimeframe = initialSource.native_timeframes.includes('1m') ? '1m' : initialSource.native_timeframes[0] ?? '1d';
        setTimeframe(initialTimeframe);
        await loadOrders(brokerResult.brokers.find((broker) => broker.status === 'ENABLED')?.broker_id ?? 'paper_simulator');
      } catch (error) {
        if (active) setNotice(errorMessage(error));
      } finally {
        if (active) setLoading(false);
      }
    })();
    return () => { active = false; };
  }, [loadOrders]);

  useEffect(() => {
    if (!selected) return;
    const nextTimeframe = availableTimeframes.includes(timeframe) ? timeframe : availableTimeframes[0] ?? '1d';
    if (nextTimeframe !== timeframe) {
      setTimeframe(nextTimeframe);
      return;
    }
    void loadBars(selected, nextTimeframe);
  }, [availableTimeframes, loadBars, selected, timeframe]);

  useEffect(() => {
    if (!selected) return undefined;
    let disposed = false;
    let timer: number | undefined;
    const schedule = () => {
      const polling = getRealtimePollingState({
        providerId: selected.provider.provider_id,
        assetClass: selected.instrument.asset_class,
        venueId: selected.instrument.venue_id,
      });
      if (!disposed) setLiveSession(polling.isTradingSession);
      timer = window.setTimeout(() => {
        if (!disposed && document.visibilityState === 'visible') {
          void Promise.all([loadBars(selected, timeframe, true), refreshWatchlist()]);
        }
        if (!disposed) schedule();
      }, polling.isTradingSession ? LIVE_MARKET_POLL_INTERVAL_MS : IDLE_MARKET_POLL_INTERVAL_MS);
    };
    schedule();
    return () => { disposed = true; if (timer !== undefined) window.clearTimeout(timer); };
  }, [loadBars, refreshWatchlist, selected, timeframe]);

  const marketWatch = useMemo(() => {
    const entries: Array<{ target: TerminalInstrument; last: number | null; changePercent: number | null }> = [];
    if (selected) entries.push({ target: selected, last: lastPrice, changePercent: change });
    watchlist.forEach((item) => {
      const provider = providers.find((candidate) => candidate.provider_id === item.provider_id);
      if (!provider || entries.some((entry) => entry.target.instrument.instrument_id === item.instrument_id)) return;
      entries.push({ target: watchlistTarget(item, provider), last: asNumber(item.quote?.last), changePercent: asNumber(item.quote?.change_percent) });
    });
    return entries;
  }, [change, lastPrice, providers, selected, watchlist]);

  const searchInstrument = async () => {
    if (!source || !query.trim()) return;
    setNotice(`正在从 ${providerLabel(source)} 搜索“${query.trim()}”…`);
    try {
      const result = await searchMarketInstruments(source.provider_id, query.trim());
      const instrument = result.instruments[0];
      if (!instrument) {
        setNotice(`当前数据源中未找到“${query.trim()}”。`);
        return;
      }
      setSelected({ provider: source, instrument });
      setStopLoss('');
      setTakeProfit('');
      setLimitPrice('');
      setNotice(`已切换至 ${formatInstrumentSymbol(instrument.symbol, instrument.venue_id)}；正在读取真实行情。`);
    } catch (error) {
      setNotice(errorMessage(error));
    }
  };

  const selectMarketWatch = (target: TerminalInstrument) => {
    setSourceId(target.provider.provider_id);
    setSelected(target);
    setQuery(target.instrument.symbol);
    setStopLoss('');
    setTakeProfit('');
    setLimitPrice('');
    setNotice(`已切换至 ${formatInstrumentSymbol(target.instrument.symbol, target.instrument.venue_id)}；正在读取真实行情。`);
  };

  const adjustQuantity = (delta: number) => setQuantity((value) => String(Math.max(0.0001, (asNumber(value) ?? 0) + delta)));

  const submitOrder = async (nextSide: 'BUY' | 'SELL') => {
    setSide(nextSide);
    if (!selected || !activeBroker) {
      setNotice('行情标的或可用 Broker 尚未就绪。');
      return;
    }
    if (lastPrice === null) {
      setNotice('当前没有可用的真实行情快照，不能创建订单。');
      return;
    }
    setSubmitting(true);
    try {
      const result = await submitTradingOrder({
        broker_id: activeBroker.broker_id,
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
      });
      setOrders((current) => [result.order, ...current.filter((order) => order.order_id !== result.order.order_id)]);
      setTab('orders');
      setNotice(`${result.order.status} · 已使用服务器行情 ${result.order.quote.price} 创建订单 ${result.order.order_id.slice(0, 8)}。`);
    } catch (error) {
      setNotice(errorMessage(error));
    } finally {
      setSubmitting(false);
    }
  };

  const quoteClass = change !== null && change < 0 ? 'is-negative' : 'is-up';

  return <section className="terminal-page">
    <header className="terminal-header">
      <div className="terminal-header__brand"><span className="demo-tag">{activeBroker?.execution_mode ?? 'PAPER'} TERMINAL</span><strong>MT5-style workspace</strong><span>实时行情 · 后端 Broker Adapter · {activeBroker?.display_name ?? '正在连接'}</span></div>
      <div className="terminal-account"><span><i className={`status-dot ${activeBroker ? 'status-dot--success' : 'status-dot--warning'}`} /> {activeBroker?.broker_id ?? 'broker connecting'}</span><span>行情 <strong>{source ? providerLabel(source) : '未连接'}</strong></span><span>执行 <strong>{activeBroker?.execution_mode ?? '—'}</strong></span><span>订单 <strong>{orders.length}</strong></span><button type="button" className="terminal-icon-button" aria-label="终端设置"><Settings2 size={15} /></button></div>
    </header>
    <div className="terminal-toolbar">
      <div className="terminal-toolbar__group terminal-toolbar__group--search">
        <label className="terminal-source-control"><Database size={14} /><select value={sourceId} disabled={loading} onChange={(event) => { setSourceId(event.target.value); setNotice('数据源已切换，请输入该来源可用的标的代码。'); }} aria-label="选择实时行情数据源">{providers.map((provider) => <option key={provider.provider_id} value={provider.provider_id}>{providerLabel(provider)}</option>)}</select></label>
        <form className="terminal-instrument-search" onSubmit={(event) => { event.preventDefault(); void searchInstrument(); }}><Search size={14} /><input value={query} onChange={(event) => setQuery(event.target.value)} placeholder="输入代码或名称" aria-label="搜索交易标的" /><button type="submit" className="terminal-tool" disabled={!source || loading}><Search size={13} /> 查询</button></form>
        <button type="button" className="terminal-tool" onClick={() => setCrosshair((value) => !value)}><Crosshair size={14} /> 十字线</button><button type="button" className="terminal-tool"><SlidersHorizontal size={14} /> 指标</button>
      </div>
      <div className="terminal-toolbar__group"><button type="button" className="terminal-icon-button" onClick={() => setChartZoom((value) => Math.max(.7, value - .2))} aria-label="缩小图表"><ZoomOut size={15} /></button><button type="button" className="terminal-icon-button" onClick={() => setChartZoom((value) => Math.min(1.8, value + .2))} aria-label="放大图表"><ZoomIn size={15} /></button><button type="button" className="terminal-icon-button" onClick={() => selected && void loadBars(selected, timeframe, true)} disabled={!selected || loadingBars} aria-label="刷新实时行情"><RefreshCw size={15} className={loadingBars ? 'is-spinning' : ''} /></button></div>
    </div>
    <div className="terminal-grid">
      <aside className="terminal-panel terminal-watchlist"><div className="terminal-panel__title"><span>Market Watch</span><span className={`status-chip${liveSession ? ' status-chip--success' : ''}`}>{liveSession ? 'LIVE' : 'CACHE'}</span></div><div className="terminal-watchlist__columns"><span>品种</span><span>最新</span><span>涨跌</span></div><div className="terminal-symbol-list">{marketWatch.length ? marketWatch.map(({ target, last, changePercent }) => <button key={`${target.provider.provider_id}:${target.instrument.instrument_id}`} type="button" className={`terminal-symbol${target.instrument.instrument_id === selected?.instrument.instrument_id ? ' is-selected' : ''}${changePercent !== null && changePercent < 0 ? ' is-negative' : ''}`} onClick={() => selectMarketWatch(target)}><span><strong>{formatInstrumentSymbol(target.instrument.symbol, target.instrument.venue_id)}</strong><small>{target.instrument.display_name}</small></span><span>{formatPrice(last)}</span><span>{changePercent === null ? '—' : `${changePercent >= 0 ? '+' : ''}${changePercent.toFixed(2)}%`}</span></button>) : <p className="terminal-watchlist__empty">搜索标的或在自选页添加品种后，会显示真实报价。</p>}</div><div className="terminal-watchlist__footer"><ShieldCheck size={14} /> {liveSession ? '交易时段内按数据源节流刷新' : '非交易时段使用缓存快照'}</div></aside>
      <main className="terminal-chart-panel"><div className="terminal-chart-panel__header"><div><strong>{selected ? selected.instrument.display_name : '请选择交易标的'}</strong><span>{selected ? `${formatInstrumentSymbol(selected.instrument.symbol, selected.instrument.venue_id)} · ${selected.instrument.venue_id} · ${providerLabel(selected.provider)}` : '等待市场数据连接'}</span></div><div className="terminal-timeframes">{availableTimeframes.map((item) => <button key={item} type="button" className={timeframe === item ? 'is-active' : ''} onClick={() => setTimeframe(item)}>{item}</button>)}</div></div><div className="terminal-quote-strip"><span>O <strong>{formatPrice(asNumber(latestBar?.open))}</strong></span><span>H <strong>{formatPrice(asNumber(latestBar?.high))}</strong></span><span>L <strong>{formatPrice(asNumber(latestBar?.low))}</strong></span><span>C <strong>{formatPrice(lastPrice)}</strong></span><span className={quoteClass}>{change === null ? '—' : `${change >= 0 ? '+' : ''}${change.toFixed(2)}%`}</span></div>{bars.length && selected ? <TerminalChart bars={bars} symbol={selected.instrument.symbol} chartZoom={chartZoom} stopLoss={stopLossValue} crosshair={crosshair} /> : <div className="terminal-chart-empty">{loadingBars ? <><LoaderCircle className="is-spinning" size={19} /> 正在读取真实 K 线…</> : <><TriangleAlert size={19} /> {notice}</>}</div>}<div className="terminal-chart-panel__footer"><span><i /> EMA(6) · 基于当前真实 K 线</span><span><i className="is-stop" /> 止损字段可空，设置后显示参考线</span><span>观察时间 {latestBar ? dateLabel(latestBar.close_time) : '—'} · 延迟 {loadingBars ? '读取中' : '由数据源返回'}</span></div></main>
      <aside className="terminal-panel terminal-ticket"><div className="terminal-panel__title"><span>Order ticket</span><span className={`status-chip${activeBroker?.execution_mode === 'PAPER' ? ' status-chip--warning' : ' status-chip--success'}`}>{activeBroker?.execution_mode ?? '未连接'}</span></div><div className="terminal-ticket__symbol"><strong>{selected ? formatInstrumentSymbol(selected.instrument.symbol, selected.instrument.venue_id) : '—'}</strong><label className="terminal-symbol-switch"><select value={orderType} onChange={(event) => setOrderType(event.target.value as 'MARKET' | 'LIMIT')} aria-label="选择订单类型"><option value="MARKET">市价</option><option value="LIMIT">限价</option></select><ChevronDown size={14} /></label></div><div className="terminal-ticket__quote"><span>服务器参考价 <strong>{formatPrice(lastPrice)}</strong></span><span>行情状态 <strong>{liveSession ? '实时' : '缓存'}</strong></span></div><label className="terminal-field"><span>数量（{selected?.instrument.volume_unit ?? '单位'}）</span><div className="terminal-stepper"><button type="button" onClick={() => adjustQuantity(-1)} aria-label="减少数量"><Minus size={14} /></button><input value={quantity} onChange={(event) => setQuantity(event.target.value)} inputMode="decimal" aria-label="订单数量" /><button type="button" onClick={() => adjustQuantity(1)} aria-label="增加数量"><Plus size={14} /></button></div></label>{orderType === 'LIMIT' && <label className="terminal-field"><span>限价 <b>必填</b></span><input value={limitPrice} onChange={(event) => setLimitPrice(event.target.value)} inputMode="decimal" aria-label="限价" /></label>}<label className="terminal-field"><span>止损价格 <small>字段必传 · 可为空</small></span><input value={stopLoss} onChange={(event) => setStopLoss(event.target.value)} inputMode="decimal" aria-label="止损价格" /></label><label className="terminal-field"><span>止盈价格 <small>可选</small></span><input value={takeProfit} onChange={(event) => setTakeProfit(event.target.value)} inputMode="decimal" aria-label="止盈价格" /></label><div className="terminal-risk"><span>按服务器参考价估算的止损风险</span><strong>{risk === null ? '未设置止损' : formatPrice(risk)}</strong><small>{activeBroker?.execution_mode === 'PAPER' ? 'Paper Broker 会在后端重新取价与校验。' : 'Broker Adapter 将在后端重新取价与校验。'}</small></div><div className="terminal-ticket__actions"><button type="button" className="terminal-order terminal-order--sell" disabled={submitting || !selected || !lastPrice} onClick={() => void submitOrder('SELL')}>{submitting && side === 'SELL' ? <LoaderCircle className="is-spinning" size={16} /> : <ArrowDown size={16} />} SELL</button><button type="button" className="terminal-order terminal-order--buy" disabled={submitting || !selected || !lastPrice} onClick={() => void submitOrder('BUY')}>{submitting && side === 'BUY' ? <LoaderCircle className="is-spinning" size={16} /> : <ArrowUp size={16} />} BUY</button></div><p className="terminal-ticket__disclaimer"><X size={13} /> {activeBroker?.execution_mode === 'PAPER' ? '已接入 Paper Broker；不会发送到外部券商。' : '仅已启用的 Broker Adapter 可受理订单。'}</p></aside>
    </div>
    <section className="terminal-dock"><div className="terminal-dock__tabs"><button type="button" className={tab === 'orders' ? 'is-active' : ''} onClick={() => setTab('orders')}>订单<span>{orders.length}</span></button><button type="button" className={tab === 'events' ? 'is-active' : ''} onClick={() => setTab('events')}>事件<span>{orders.length}</span></button></div><div className="terminal-dock__notice"><Check size={14} /> {notice}</div><div className="terminal-table-wrap">{tab === 'orders' ? <table className="terminal-table"><thead><tr><th>订单</th><th>标的</th><th>方向</th><th>类型</th><th>数量</th><th>服务器参考价</th><th>止损 / 止盈</th><th>状态</th></tr></thead><tbody>{orders.length ? orders.map((order) => <tr key={order.order_id}><td title={order.order_id}>{order.order_id.slice(0, 8)}</td><td>{order.instrument_id}</td><td className={order.side === 'BUY' ? 'is-positive' : 'is-negative'}>{order.side}</td><td>{order.order_type}</td><td>{order.quantity}</td><td>{order.quote.price}</td><td>{order.stop_loss_price ?? '—'} / {order.take_profit_price ?? '—'}</td><td><span className="terminal-state">{order.status}</span></td></tr>) : <tr><td colSpan={8} className="terminal-table__empty">尚无已受理订单。提交后会由后端 Broker Adapter 返回结果。</td></tr>}</tbody></table> : <table className="terminal-table"><thead><tr><th>时间</th><th>事件</th><th>订单</th><th>行情来源</th><th>行情快照</th><th>说明</th><th>状态</th></tr></thead><tbody>{orders.length ? orders.map((order) => <tr key={`event-${order.order_id}`}><td>{timestampLabel(order.submitted_at)}</td><td>trading.order.accepted</td><td>{order.order_id.slice(0, 8)}</td><td>{order.quote.provider_id}</td><td>{order.quote.source_hash}</td><td>{order.message}</td><td><span className="terminal-state">{order.status}</span></td></tr>) : <tr><td colSpan={7} className="terminal-table__empty">暂无后端交易事件。</td></tr>}</tbody></table>}</div></section>
  </section>;
}
