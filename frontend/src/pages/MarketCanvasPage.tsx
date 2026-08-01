import { ArrowRight, CandlestickChart, Check, Database, Layers3, RefreshCw, ScanSearch, Search, SlidersHorizontal } from 'lucide-react';
import { useMemo, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import './pages.css';

type AssetMarket = 'A 股' | '期货' | '加密货币' | '美股' | '外汇';
type MarketFilter = '全部' | AssetMarket;
type ProviderOption = { id: string; label: string; state: '本地回放' | '适配器预留' };
type Bar = [number, number, number, number];

type MarketInstrument = {
  assetMarket: AssetMarket;
  instrumentId: string;
  symbol: string;
  name: string;
  venue: string;
  quoteCurrency: string;
  last: number;
  change: number;
  precision: number;
  timeframe: string;
  session: string;
  transformer: string;
  sources: ProviderOption[];
  bars: Bar[];
};

function createBars(base: number, swing: number): Bar[] {
  return Array.from({ length: 32 }, (_, index) => {
    const close = base + Math.sin(index * .72) * swing + (index - 16) * swing * .1;
    const open = index === 0 ? close - swing * .18 : base + Math.sin((index - 1) * .72) * swing + (index - 17) * swing * .1;
    return [open, Math.max(open, close) + swing * .28, Math.min(open, close) - swing * .24, close];
  });
}

const instruments: MarketInstrument[] = [
  { assetMarket: 'A 股', instrumentId: 'EQUITY:CN.SSE:600519', symbol: '600519.SH', name: '贵州茅台', venue: 'SSE', quoteCurrency: 'CNY', last: 778.03, change: 0.78, precision: 2, timeframe: '1d', session: '已收盘', transformer: 'parquet-bar-v1', sources: [{ id: 'parquet_replay', label: 'Parquet Replay', state: '本地回放' }, { id: 'tushare', label: 'A 股 Provider', state: '适配器预留' }], bars: createBars(758, 18) },
  { assetMarket: '期货', instrumentId: 'FUTURE:CN.CFFEX:IF2608', symbol: 'IF2608', name: '沪深 300 股指期货', venue: 'CFFEX', quoteCurrency: 'CNY', last: 4062.6, change: -0.18, precision: 1, timeframe: '15m', session: '已收盘', transformer: 'mt5-bar-v1', sources: [{ id: 'parquet_replay', label: 'Parquet Replay', state: '本地回放' }, { id: 'mt5', label: 'MT5 Gateway', state: '适配器预留' }], bars: createBars(4066, 38) },
  { assetMarket: '加密货币', instrumentId: 'CRYPTO:BINANCE:BTCUSDT', symbol: 'BTCUSDT', name: 'Bitcoin / Tether', venue: 'BINANCE', quoteCurrency: 'USDT', last: 104382.16, change: 1.26, precision: 2, timeframe: '1h', session: '连续交易', transformer: 'binance-kline-v1', sources: [{ id: 'parquet_replay', label: 'Parquet Replay', state: '本地回放' }, { id: 'binance', label: 'Binance Gateway', state: '适配器预留' }], bars: createBars(101200, 2100) },
  { assetMarket: '美股', instrumentId: 'EQUITY:US.NASDAQ:AAPL', symbol: 'AAPL', name: 'Apple Inc.', venue: 'NASDAQ', quoteCurrency: 'USD', last: 213.15, change: 0.51, precision: 2, timeframe: '1d', session: '盘后', transformer: 'us-equity-bar-v1', sources: [{ id: 'parquet_replay', label: 'Parquet Replay', state: '本地回放' }, { id: 'us_equity', label: 'US Equity Gateway', state: '适配器预留' }], bars: createBars(208, 5.5) },
  { assetMarket: '外汇', instrumentId: 'FX:OTC:USD/CNH', symbol: 'USD/CNH', name: '美元 / 离岸人民币', venue: 'OTC', quoteCurrency: 'CNH', last: 7.1837, change: -0.06, precision: 4, timeframe: '4h', session: '交易中', transformer: 'mt5-bar-v1', sources: [{ id: 'parquet_replay', label: 'Parquet Replay', state: '本地回放' }, { id: 'mt5', label: 'MT5 Gateway', state: '适配器预留' }], bars: createBars(7.17, .045) },
];

const providers: ProviderOption[] = [
  { id: 'parquet_replay', label: 'Parquet Replay', state: '本地回放' },
  { id: 'mt5', label: 'MT5 Gateway', state: '适配器预留' },
  { id: 'binance', label: 'Binance Gateway', state: '适配器预留' },
  { id: 'tushare', label: 'A 股 Provider', state: '适配器预留' },
  { id: 'us_equity', label: 'US Equity Gateway', state: '适配器预留' },
];

const markets: MarketFilter[] = ['全部', 'A 股', '期货', '加密货币', '美股', '外汇'];
const timeframes = ['1m', '5m', '15m', '30m', '1h', '4h', '1d', '1month'];

function formatPrice(value: number, precision: number) {
  return value.toLocaleString('en-US', { minimumFractionDigits: precision, maximumFractionDigits: precision });
}

function MarketCandleChart({ instrument }: { instrument: MarketInstrument }) {
  const width = 860;
  const height = 390;
  const pad = { top: 24, right: 76, bottom: 34, left: 16 };
  const highs = instrument.bars.map((bar) => bar[1]);
  const lows = instrument.bars.map((bar) => bar[2]);
  const min = Math.min(...lows) - (Math.max(...highs) - Math.min(...lows)) * .08;
  const max = Math.max(...highs) + (Math.max(...highs) - Math.min(...lows)) * .08;
  const usableWidth = width - pad.left - pad.right;
  const usableHeight = height - pad.top - pad.bottom;
  const step = usableWidth / instrument.bars.length;
  const y = (value: number) => pad.top + (max - value) / (max - min) * usableHeight;
  const average = instrument.bars.map((_, index) => instrument.bars.slice(Math.max(0, index - 5), index + 1).reduce((sum, bar) => sum + bar[3], 0) / Math.min(index + 1, 6));
  const movingAverage = average.map((value, index) => `${pad.left + step * index + step / 2},${y(value)}`).join(' ');
  const latest = instrument.bars.at(-1)?.[3] ?? instrument.last;

  return <svg className="candle-chart market-data-chart" viewBox={`0 0 ${width} ${height}`} role="img" aria-label={`${instrument.name} ${instrument.timeframe} 静态 K 线图`}>
    {[0, .2, .4, .6, .8, 1].map((fraction) => <line key={fraction} x1={pad.left} x2={width - pad.right} y1={pad.top + usableHeight * fraction} y2={pad.top + usableHeight * fraction} className="chart-grid" />)}
    {[0, .25, .5, .75, 1].map((fraction) => <text key={fraction} x={width - pad.right + 10} y={pad.top + usableHeight * fraction + 4} className="chart-axis">{formatPrice(max - (max - min) * fraction, instrument.precision)}</text>)}
    {instrument.bars.map(([open, high, low, close], index) => { const x = pad.left + step * index + step / 2; const up = close >= open; const color = up ? 'var(--color-profit)' : 'var(--color-loss)'; const top = y(Math.max(open, close)); const bottom = y(Math.min(open, close)); return <g key={`${instrument.symbol}-${index}`}><line x1={x} x2={x} y1={y(high)} y2={y(low)} stroke={color} strokeWidth="1.5"/><rect x={x - Math.max(3, step * .25)} y={top} width={Math.max(6, step * .5)} height={Math.max(2, bottom - top)} fill={color} rx="1"/></g>; })}
    <polyline points={movingAverage} fill="none" stroke="#7f9bca" strokeWidth="2" strokeLinejoin="round"/>
    <line x1={pad.left} x2={width - pad.right} y1={y(latest)} y2={y(latest)} className="market-data-chart__quote-line"/><rect x={width - pad.right + 4} y={y(latest) - 11} width="64" height="21" rx="3" className="market-data-chart__quote-box"/><text x={width - pad.right + 36} y={y(latest) + 4} textAnchor="middle" className="market-data-chart__quote-text">{formatPrice(latest, instrument.precision)}</text>
    <text x={pad.left} y={height - 12} className="chart-axis">历史</text><text x={width * .47} y={height - 12} className="chart-axis">回放</text><text x={width - pad.right - 20} y={height - 12} className="chart-axis">当前</text>
  </svg>;
}

export default function MarketCanvasPage() {
  const [sourceId, setSourceId] = useState('parquet_replay');
  const [marketFilter, setMarketFilter] = useState<MarketFilter>('全部');
  const [query, setQuery] = useState('');
  const [resultId, setResultId] = useState<string | null>(null);
  const [searchMessage, setSearchMessage] = useState('请选择数据来源后，输入标的代码或 instrument_id 进行搜索。');
  const [interval, setInterval] = useState('1d');
  const navigate = useNavigate();
  const source = providers.find((item) => item.id === sourceId) ?? providers[0];
  const eligibleInstruments = useMemo(() => instruments.filter((instrument) => instrument.sources.some((item) => item.id === source.id) && (marketFilter === '全部' || instrument.assetMarket === marketFilter)), [marketFilter, source.id]);
  const selected = resultId ? instruments.find((instrument) => instrument.instrumentId === resultId) ?? null : null;

  const clearResult = (message: string) => {
    setResultId(null);
    setSearchMessage(message);
  };

  const searchInstrument = () => {
    const keyword = query.trim().toLowerCase();
    if (!keyword) {
      clearResult('请输入标的代码或 instrument_id，例如 600519.SH、BTCUSDT 或 AAPL。');
      return;
    }
    const match = eligibleInstruments.find((instrument) => `${instrument.symbol} ${instrument.instrumentId} ${instrument.name}`.toLowerCase().includes(keyword));
    if (!match) {
      clearResult(`当前来源与市场范围内未找到“${query.trim()}”。请调整来源或搜索代码。`);
      return;
    }
    setResultId(match.instrumentId);
    setInterval(match.timeframe);
    setSearchMessage(`已从 ${source.label} 的本地投影中找到 ${match.symbol}。`);
  };

  return <section className="market-page">
    <header className="market-header">
      <div><span className="eyebrow">DATA HUB · MARKET PROJECTION</span><h2>市场行情</h2><p>先选择 K 线数据来源，再按标的代码搜索统一资产目录；搜索成功后才展示行情快照。</p></div>
      <div className="market-header__stats"><div><small>SOURCE</small><strong>{source.id}</strong></div><div className={selected && selected.change < 0 ? 'market-down' : 'market-up'}><small>RESULT</small><strong>{selected ? selected.symbol : '等待搜索'}</strong></div><span className="demo-tag">本地 fixture</span></div>
    </header>

    <section className="market-source-bar" aria-label="数据来源与市场范围选择">
      <label className="market-source-picker"><span><Database size={15} /> K 线数据来源</span><select value={source.id} onChange={(event) => { setSourceId(event.target.value); clearResult('数据来源已切换；请重新搜索标的。'); }} aria-label="选择 K 线数据来源">{providers.map((item) => <option key={item.id} value={item.id}>{item.label} · {item.state}</option>)}</select></label>
      <div className="market-scope-switch" aria-label="市场范围筛选">{markets.map((item) => <button key={item} type="button" className={marketFilter === item ? 'is-active' : ''} onClick={() => { setMarketFilter(item); clearResult('市场范围已切换；请重新搜索标的。'); }}>{item}</button>)}</div>
    </section>

    <form className="market-search-bar" onSubmit={(event) => { event.preventDefault(); searchInstrument(); }}><label><Search size={17} /><input value={query} onChange={(event) => setQuery(event.target.value)} placeholder="输入标的代码或 instrument_id，例如 600519.SH / BTCUSDT / AAPL" aria-label="搜索市场标的" /></label><button className="primary-button" type="submit"><Search size={15} /> 搜索标的</button></form>

    {!selected ? <section className="market-search-empty"><Search size={23} /><h3>搜索后展示市场行情</h3><p>{searchMessage}</p><div><span>当前范围可搜索：</span>{eligibleInstruments.map((instrument) => <button type="button" key={instrument.instrumentId} onClick={() => setQuery(instrument.symbol)}>{instrument.symbol}</button>)}</div></section> : <>
      <section className="market-instrument-strip"><div><span className="market-instrument-strip__market">{selected.venue}</span><strong>{selected.symbol}</strong><span>{selected.name}</span></div><code>{selected.instrumentId}</code><div className="market-instrument-strip__quote"><span>LAST</span><strong>{formatPrice(selected.last, selected.precision)}</strong><em className={selected.change >= 0 ? 'is-positive' : 'is-negative'}>{selected.change >= 0 ? '+' : ''}{selected.change.toFixed(2)}%</em></div></section>
      <div className="market-toolbar"><div className="segmented-control market-timeframe-control" aria-label="K 线周期选择">{timeframes.map((item) => <button key={item} type="button" onClick={() => setInterval(item)} className={interval === item ? 'is-active' : ''}>{item}</button>)}</div><div><button className="toolbar-button is-active" type="button"><Layers3 size={15} /> 快照字段</button><button className="toolbar-button" type="button"><SlidersHorizontal size={15} /> 指标</button><button className="toolbar-button" type="button"><RefreshCw size={15} /> 刷新投影</button></div></div>
      <div className="market-data-layout"><main className="market-chart-card"><div className="market-chart-card__header"><span><CandlestickChart size={17} /> {interval} K 线 · {selected.venue}</span><span>EMA 20 · canonical bar fixture</span></div><MarketCandleChart instrument={selected} /><div className="chart-legend"><span><i className="legend-line" /> EMA 20</span><span><i className="legend-dot" /> {source.label}</span><span>统一报价货币 {selected.quoteCurrency}</span></div></main><aside className="market-aside"><div className="market-aside__card"><div className="panel-title"><span>数据中台投影</span><span className={`status-chip${source.state === '本地回放' ? ' status-chip--success' : ' status-chip--warning'}`}>{source.state}</span></div><dl className="metric-list"><div><dt>provider_id</dt><dd>{source.id}</dd></div><div><dt>transformer</dt><dd>{selected.transformer}</dd></div><div><dt>canonical topic</dt><dd>market.snapshot.v1</dd></div><div><dt>snapshot_id</dt><dd>9f82…d71a</dd></div><div><dt>quality</dt><dd><span className="market-quality"><Check size={12} /> valid</span></dd></div></dl></div><div className="market-aside__card market-aside__card--accent"><ScanSearch size={19} /><h3>统一资产与来源映射</h3><p>前端按 <code>instrument_id</code> 和 Provider 映射查询行情投影；后续由数据中台 API 替换本地 fixture。</p><button className="secondary-button" type="button" onClick={() => navigate('/watchlist')}>查看自选资产 <ArrowRight size={15} /></button></div><div className="market-aside__card"><div className="panel-title"><span>快照规格</span><span>{selected.session}</span></div><dl className="metric-list"><div><dt>timeframe</dt><dd>{interval}</dd></div><div><dt>venue</dt><dd>{selected.venue}</dd></div><div><dt>quote_currency</dt><dd>{selected.quoteCurrency}</dd></div><div><dt>schema</dt><dd>CanonicalMarketBar</dd></div></dl></div></aside></div>
    </>}
  </section>;
}
