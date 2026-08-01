import { ArrowRight, CandlestickChart, Check, Database, Layers3, RefreshCw, ScanSearch, Search, SlidersHorizontal } from 'lucide-react';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import {
  type AssetClass,
  type CanonicalMarketBar,
  type CanonicalTimeframe,
  type CatalogInstrument,
  getMarketBars,
  listMarketProviders,
  type MarketBarsResult,
  MarketApiError,
  type MarketProvider,
  searchMarketInstruments,
} from '../services/marketApi';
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

function apiErrorMessage(error: unknown) {
  if (error instanceof MarketApiError) {
    return error.code ? `${error.code}：${error.message}` : error.message;
  }
  return '市场数据请求失败，请稍后重试。';
}

function MarketCandleChart({ name, symbol, bars, precision }: { name: string; symbol: string; bars: ChartBar[]; precision: number }) {
  const width = 860;
  const height = 390;
  const pad = { top: 24, right: 76, bottom: 34, left: 16 };
  const highs = bars.map((bar) => bar[1]);
  const lows = bars.map((bar) => bar[2]);
  const rawMin = Math.min(...lows);
  const rawMax = Math.max(...highs);
  const range = Math.max(rawMax - rawMin, Math.abs(rawMax) * .01, 1);
  const min = rawMin - range * .08;
  const max = rawMax + range * .08;
  const usableWidth = width - pad.left - pad.right;
  const usableHeight = height - pad.top - pad.bottom;
  const step = usableWidth / bars.length;
  const y = (value: number) => pad.top + (max - value) / (max - min) * usableHeight;
  const average = bars.map((_, index) => bars.slice(Math.max(0, index - 5), index + 1).reduce((sum, bar) => sum + bar[3], 0) / Math.min(index + 1, 6));
  const movingAverage = average.map((value, index) => `${pad.left + step * index + step / 2},${y(value)}`).join(' ');
  const latest = bars.at(-1)?.[3] ?? 0;

  return <svg className="candle-chart market-data-chart" viewBox={`0 0 ${width} ${height}`} role="img" aria-label={`${name} ${symbol} K 线图`}>
    {[0, .2, .4, .6, .8, 1].map((fraction) => <line key={fraction} x1={pad.left} x2={width - pad.right} y1={pad.top + usableHeight * fraction} y2={pad.top + usableHeight * fraction} className="chart-grid" />)}
    {[0, .25, .5, .75, 1].map((fraction) => <text key={fraction} x={width - pad.right + 10} y={pad.top + usableHeight * fraction + 4} className="chart-axis">{formatPrice(max - (max - min) * fraction, precision)}</text>)}
    {bars.map(([open, high, low, close], index) => {
      const x = pad.left + step * index + step / 2;
      const up = close >= open;
      const color = up ? 'var(--color-profit)' : 'var(--color-loss)';
      const top = y(Math.max(open, close));
      const bottom = y(Math.min(open, close));
      return <g key={`${symbol}-${index}`}><line x1={x} x2={x} y1={y(high)} y2={y(low)} stroke={color} strokeWidth="1.5" /><rect x={x - Math.max(3, step * .25)} y={top} width={Math.max(6, step * .5)} height={Math.max(2, bottom - top)} fill={color} rx="1" /></g>;
    })}
    <polyline points={movingAverage} fill="none" stroke="#7f9bca" strokeWidth="2" strokeLinejoin="round" />
    <line x1={pad.left} x2={width - pad.right} y1={y(latest)} y2={y(latest)} className="market-data-chart__quote-line" /><rect x={width - pad.right + 4} y={y(latest) - 11} width="64" height="21" rx="3" className="market-data-chart__quote-box" /><text x={width - pad.right + 36} y={y(latest) + 4} textAnchor="middle" className="market-data-chart__quote-text">{formatPrice(latest, precision)}</text>
    <text x={pad.left} y={height - 12} className="chart-axis">历史</text><text x={width * .47} y={height - 12} className="chart-axis">K 线</text><text x={width - pad.right - 20} y={height - 12} className="chart-axis">当前</text>
  </svg>;
}

export default function MarketCanvasPage() {
  const [providers, setProviders] = useState<MarketProvider[]>([]);
  const [sourceId, setSourceId] = useState('');
  const [marketFilter, setMarketFilter] = useState<MarketFilter>('全部');
  const [query, setQuery] = useState('');
  const [selected, setSelected] = useState<CatalogInstrument | null>(null);
  const [barsResult, setBarsResult] = useState<MarketBarsResult | null>(null);
  const [interval, setInterval] = useState<CanonicalTimeframe>('1d');
  const [searchMessage, setSearchMessage] = useState('正在读取已启用的数据来源…');
  const [loadingProviders, setLoadingProviders] = useState(true);
  const [loadingBars, setLoadingBars] = useState(false);
  const navigate = useNavigate();

  const source = providers.find((provider) => provider.provider_id === sourceId) ?? null;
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
        setSearchMessage('请选择来源和市场范围，再搜索已审核标的。当前 MVP 已登记 600519、000001。');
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

  const clearSelection = (message: string) => {
    setSelected(null);
    setBarsResult(null);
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
        setSearchMessage(`当前来源与市场范围内未找到“${keyword}”。MVP 仅承诺已登记标的。`);
        return;
      }
      const providerTimeframes = new Set([...instrument.native_timeframes, ...instrument.derived_timeframes]);
      const nextTimeframe = providerTimeframes.has(interval) ? interval : instrument.native_timeframes.includes('1d') ? '1d' : instrument.native_timeframes[0];
      setSelected(instrument);
      setInterval(nextTimeframe);
      await loadBars(source.provider_id, instrument, nextTimeframe);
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
      <div><span className="eyebrow">DATA HUB · MARKET PROJECTION</span><h2>市场行情</h2><p>先选择真实数据来源，再搜索已审核标的；所有行情均经数据中台规范转换后返回。</p></div>
      <div className="market-header__stats"><div><small>SOURCE</small><strong>{source?.provider_id ?? '连接中'}</strong></div><div className={change < 0 ? 'market-down' : 'market-up'}><small>RESULT</small><strong>{selected?.symbol ?? '等待搜索'}</strong></div><span className={`status-chip${barsResult?.freshness === 'STALE' ? ' status-chip--warning' : ' status-chip--success'}`}>{loadingProviders ? '连接中' : barsResult?.cache_status ?? 'API 已连接'}</span></div>
    </header>

    <section className="market-source-bar" aria-label="数据来源与市场范围选择">
      <label className="market-source-picker"><span><Database size={15} /> K 线数据来源</span><select value={sourceId} disabled={loadingProviders || !source} onChange={(event) => { const next = providers.find((provider) => provider.provider_id === event.target.value); setSourceId(event.target.value); setInterval(next?.native_timeframes.includes('1d') ? '1d' : next?.native_timeframes[0] ?? '1m'); clearSelection('数据来源已切换；请重新搜索标的。'); }} aria-label="选择 K 线数据来源">{providers.map((provider) => <option key={provider.provider_id} value={provider.provider_id}>{displayProvider(provider)} · {provider.quality_tier}</option>)}</select></label>
      <div className="market-scope-switch" aria-label="市场范围筛选">{marketFilters.map((item) => <button key={item} type="button" className={marketFilter === item ? 'is-active' : ''} onClick={() => { setMarketFilter(item); clearSelection('市场范围已切换；请重新搜索标的。'); }}>{item}</button>)}</div>
    </section>

    <form className="market-search-bar" onSubmit={(event) => { event.preventDefault(); void searchInstrument(); }}><label><Search size={17} /><input value={query} onChange={(event) => setQuery(event.target.value)} placeholder="输入代码、名称或 instrument_id，例如 600519 / 贵州茅台" aria-label="搜索市场标的" /></label><button className="primary-button" type="submit" disabled={!source || loadingProviders}><Search size={15} /> 搜索标的</button></form>

    {!selected ? <section className="market-search-empty"><Search size={23} /><h3>搜索后展示市场行情</h3><p>{searchMessage}</p>{source?.provider_id === 'eastmoney_public' && <div><span>已登记的 A 股标的：</span>{['600519', '000001'].map((symbol) => <button type="button" key={symbol} onClick={() => setQuery(symbol)}>{symbol}</button>)}</div>}</section> : <>
      <section className="market-instrument-strip"><div><span className="market-instrument-strip__market">{selected.venue_id}</span><strong>{selected.symbol}</strong><span>{selected.display_name}</span></div><code>{selected.instrument_id}</code><div className="market-instrument-strip__quote"><span>LAST</span><strong>{chartBars.length ? formatPrice(latest, precision) : '—'}</strong><em className={change >= 0 ? 'is-positive' : 'is-negative'}>{chartBars.length ? `${change >= 0 ? '+' : ''}${change.toFixed(2)}%` : '—'}</em></div></section>
      <div className="market-toolbar"><div className="segmented-control market-timeframe-control" aria-label="K 线周期选择">{supportedTimeframes.map((item) => <button key={item} type="button" onClick={() => selectTimeframe(item)} className={interval === item ? 'is-active' : ''}>{item}</button>)}</div><div><button className="toolbar-button is-active" type="button"><Layers3 size={15} /> 规范字段</button><button className="toolbar-button" type="button" disabled><SlidersHorizontal size={15} /> 指标</button><button className="toolbar-button" type="button" onClick={refresh} disabled={loadingBars}><RefreshCw size={15} /> {loadingBars ? '读取中' : '刷新行情'}</button></div></div>
      {chartBars.length ? <div className="market-data-layout"><main className="market-chart-card"><div className="market-chart-card__header"><span><CandlestickChart size={17} /> {interval} K 线 · {selected.venue_id}</span><span>EMA 6 · CanonicalMarketBar</span></div><MarketCandleChart name={selected.display_name} symbol={selected.symbol} bars={chartBars} precision={precision} /><div className="chart-legend"><span><i className="legend-line" /> EMA 6</span><span><i className="legend-dot" /> {displayProvider(source!)}</span><span>统一报价货币 {selected.quote_currency}</span></div></main><aside className="market-aside"><div className="market-aside__card"><div className="panel-title"><span>数据中台投影</span><span className={`status-chip${barsResult?.freshness === 'STALE' ? ' status-chip--warning' : ' status-chip--success'}`}>{barsResult?.cache_status}</span></div><dl className="metric-list"><div><dt>provider_id</dt><dd>{source?.provider_id}</dd></div><div><dt>transformer</dt><dd>{latestBar?.source.transformer_version}</dd></div><div><dt>quality</dt><dd><span className="market-quality"><Check size={12} /> {latestBar?.quality_status}</span></dd></div><div><dt>fetched_at</dt><dd>{barsResult ? new Date(barsResult.fetched_at).toLocaleTimeString() : '—'}</dd></div><div><dt>latency</dt><dd>{barsResult?.provider_latency_ms ?? '—'} ms</dd></div></dl></div><div className="market-aside__card market-aside__card--accent"><ScanSearch size={19} /><h3>统一资产与来源映射</h3><p>前端仅提交 <code>instrument_id</code> 与规范周期；不会暴露或拼接 Provider 私有 secid、klt 参数。</p><button className="secondary-button" type="button" onClick={() => navigate('/watchlist')}>查看自选资产 <ArrowRight size={15} /></button></div><div className="market-aside__card"><div className="panel-title"><span>快照规格</span><span>{latestBar?.is_closed ? '已闭合' : '形成中'}</span></div><dl className="metric-list"><div><dt>timeframe</dt><dd>{interval}</dd></div><div><dt>venue</dt><dd>{selected.venue_id}</dd></div><div><dt>quote_currency</dt><dd>{selected.quote_currency}</dd></div><div><dt>schema</dt><dd>CanonicalMarketBar</dd></div></dl></div></aside></div> : <section className="market-search-empty"><CandlestickChart size={23} /><h3>{loadingBars ? '正在读取规范 K 线…' : '暂无可展示的 K 线'}</h3><p>{searchMessage}</p><button className="secondary-button" type="button" onClick={refresh} disabled={loadingBars}><RefreshCw size={15} /> 重试</button></section>}
    </>}
  </section>;
}
