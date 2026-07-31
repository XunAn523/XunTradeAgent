import { useMemo, useState } from 'react';
import { ArrowRight, CandlestickChart, Check, Crosshair, Eye, Layers3, ScanSearch, SlidersHorizontal, Sparkles } from 'lucide-react';
import { useNavigate } from 'react-router-dom';
import { demoBars } from '../demo/data';
import './pages.css';

const intervals = ['1D', '4H', '1H'];

function CandleChart({ overlays }: { overlays: boolean }) {
  const dimensions = { width: 760, height: 390, top: 22, bottom: 44, left: 18, right: 18 };
  const highs = demoBars.map((bar) => bar[1]);
  const lows = demoBars.map((bar) => bar[2]);
  const min = Math.min(...lows) - 4;
  const max = Math.max(...highs) + 4;
  const usableHeight = dimensions.height - dimensions.top - dimensions.bottom;
  const xStep = (dimensions.width - dimensions.left - dimensions.right) / demoBars.length;
  const y = (value: number) => dimensions.top + (max - value) / (max - min) * usableHeight;
  const average = demoBars.map((_, index) => demoBars.slice(Math.max(0, index - 5), index + 1).reduce((sum, bar) => sum + bar[3], 0) / Math.min(index + 1, 6));
  const movingAverage = average.map((value, index) => `${dimensions.left + xStep * index + xStep / 2},${y(value)}`).join(' ');
  return <svg className="candle-chart" viewBox={`0 0 ${dimensions.width} ${dimensions.height}`} role="img" aria-label="固定的贵州茅台日线演示 K 线图">
    {[0, .25, .5, .75, 1].map((point) => <line key={point} x1={dimensions.left} x2={dimensions.width - dimensions.right} y1={dimensions.top + usableHeight * point} y2={dimensions.top + usableHeight * point} className="chart-grid" />)}
    {demoBars.map((bar, index) => { const [open, high, low, close] = bar; const x = dimensions.left + xStep * index + xStep / 2; const up = close >= open; const color = up ? 'var(--color-profit)' : 'var(--color-loss)'; const top = y(Math.max(open, close)); const bottom = y(Math.min(open, close)); return <g key={`${open}-${index}`}><line x1={x} x2={x} y1={y(high)} y2={y(low)} stroke={color} strokeWidth="1.5"/><rect x={x - Math.max(3, xStep * .25)} y={top} width={Math.max(6, xStep * .5)} height={Math.max(2, bottom - top)} fill={color} rx="1" /></g>; })}
    <polyline points={movingAverage} fill="none" stroke="#7f9bca" strokeWidth="2" strokeLinejoin="round" />
    {overlays && <g className="chart-overlay"><line x1={dimensions.left} x2={dimensions.width - dimensions.right} y1={y(748)} y2={y(748)} stroke="#eab308" strokeDasharray="5 5"/><text x={dimensions.width - dimensions.right - 4} y={y(748) - 7} textAnchor="end">Risk boundary 748.00</text><circle cx={dimensions.left + xStep * 23} cy={y(765)} r="7" fill="#4161a4"/><text x={dimensions.left + xStep * 23 + 12} y={y(765) + 4}>Agent note</text></g>}
    <text x={dimensions.left} y={dimensions.height - 16} className="chart-axis">Jun</text><text x={dimensions.width * .48} y={dimensions.height - 16} className="chart-axis">Jul</text><text x={dimensions.width - dimensions.right - 18} y={dimensions.height - 16} className="chart-axis">Now</text>
  </svg>;
}

export default function MarketCanvasPage() {
  const [interval, setInterval] = useState('1D');
  const [overlays, setOverlays] = useState(true);
  const navigate = useNavigate();
  const latest = useMemo(() => demoBars.at(-1)!, []);
  return <section className="market-page"><header className="market-header"><div><span className="eyebrow">MARKET VIEW · REFERENCE STYLE</span><h2>贵州茅台 <span>600519.SH</span></h2><p>上海证券交易所 · 静态 OHLC fixture</p></div><div className="market-header__stats"><div><small>LAST</small><strong>{latest[3].toFixed(2)}</strong></div><div className="market-up"><small>CHANGE</small><strong>+0.78%</strong></div><span className="demo-tag">演示数据</span></div></header><div className="market-toolbar"><div className="segmented-control">{intervals.map((item) => <button key={item} type="button" onClick={() => setInterval(item)} className={interval === item ? 'is-active' : ''}>{item}</button>)}</div><div><button className={`toolbar-button${overlays ? ' is-active' : ''}`} type="button" onClick={() => setOverlays((value) => !value)}><Layers3 size={15} /> 标注</button><button className="toolbar-button" type="button"><Crosshair size={15} /> 十字光标</button><button className="toolbar-button" type="button"><SlidersHorizontal size={15} /> 指标</button></div></div><div className="market-layout"><main className="market-chart-card"><div className="market-chart-card__header"><span><CandlestickChart size={17} /> {interval} Candles</span><span>EMA 20 · ATR 14</span></div><CandleChart overlays={overlays} /><div className="chart-legend"><span><i className="legend-line" /> EMA 20</span><span><i className="legend-line legend-line--risk" /> Risk boundary</span><span><i className="legend-dot" /> Agent event</span></div></main><aside className="market-aside"><div className="market-aside__card"><div className="panel-title"><span>Snapshot quality</span><span className="status-chip status-chip--success"><Check size={12} /> 已收盘</span></div><dl className="metric-list"><div><dt>snapshot_id</dt><dd>9f82…d71a</dd></div><div><dt>source</dt><dd>parquet_replay</dd></div><div><dt>revision</dt><dd>1 · active</dd></div><div><dt>EMA20</dt><dd>761.36</dd></div><div><dt>ATR14</dt><dd>18.52</dd></div></dl></div><div className="market-aside__card market-aside__card--accent"><ScanSearch size={19} /><h3>研究这张图</h3><p>将当前标的和静态快照作为本地上下文带入 Agent 演示。</p><button className="secondary-button" type="button" onClick={() => navigate('/research')}>进入研究回合 <ArrowRight size={15} /></button></div><div className="market-aside__card"><div className="panel-title"><span>Agent annotations</span><Eye size={15} /></div><button className="annotation-row" type="button"><span>01</span> EMA 趋势保持 <ArrowRight size={14} /></button><button className="annotation-row" type="button"><span>02</span> 748.00 风险边界 <ArrowRight size={14} /></button></div></aside></div></section>;
}
