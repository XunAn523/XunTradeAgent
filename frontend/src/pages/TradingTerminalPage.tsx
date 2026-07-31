import { useMemo, useState } from 'react';
import { ArrowDown, ArrowUp, Check, ChevronDown, Crosshair, Minus, Plus, Settings2, ShieldCheck, SlidersHorizontal, X, ZoomIn, ZoomOut } from 'lucide-react';
import { demoBars } from '../demo/data';
import './pages.css';

type TerminalSymbol = {
  code: string;
  name: string;
  bid: number;
  ask: number;
  change: number;
  className?: string;
};

const terminalSymbols: TerminalSymbol[] = [
  { code: '600519.SH', name: '贵州茅台', bid: 777.96, ask: 778.03, change: 0.78 },
  { code: '000001.SZ', name: '平安银行', bid: 11.78, ask: 11.80, change: 0.34 },
  { code: 'IF2608', name: '沪深 300 主连', bid: 4062.2, ask: 4062.6, change: -0.18, className: 'is-negative' },
  { code: 'AU2608', name: '沪金主连', bid: 1087.14, ask: 1087.28, change: 0.42 },
  { code: 'USD/CNH', name: '美元离岸人民币', bid: 7.1832, ask: 7.1837, change: -0.06, className: 'is-negative' },
];

const terminalRows = {
  交易: [
    ['#P-00018', '600519.SH', 'BUY', '100', '765.00', '778.03', '+1,303.00', 'accepted'],
    ['#P-00017', '000001.SZ', 'BUY', '1,000', '11.56', '11.80', '+240.00', 'filled'],
  ],
  持仓: [
    ['POS-024', '600519.SH', 'LONG', '100', '765.00', '778.03', '+1,303.00', 'paper'],
    ['POS-021', '000001.SZ', 'LONG', '1,000', '11.56', '11.80', '+240.00', 'paper'],
  ],
  历史: [
    ['#P-00014', 'IF2608', 'SELL', '1', '4,092.0', '4,076.4', '+15.6', 'filled'],
    ['#P-00011', 'AU2608', 'BUY', '2', '1,072.4', '1,079.8', '+14.8', 'filled'],
  ],
  日志: [
    ['15:00:02', 'market.snapshot', 'OK', '—', '9f82…d71a', '已收盘', '—', 'local fixture'],
    ['15:00:07', 'trading.precheck', 'OK', '—', 'DEMO-00018', '止损有效', '—', 'local fixture'],
  ],
};

function TerminalChart({ symbol, chartZoom, crosshair }: { symbol: TerminalSymbol; chartZoom: number; crosshair: boolean }) {
  const width = 900;
  const height = 430;
  const pad = { top: 24, right: 68, bottom: 34, left: 14 };
  const visible = demoBars.slice(Math.max(0, demoBars.length - Math.round(22 / chartZoom)));
  const highs = visible.map((bar) => bar[1]);
  const lows = visible.map((bar) => bar[2]);
  const min = Math.min(...lows) - 4;
  const max = Math.max(...highs) + 4;
  const usableWidth = width - pad.left - pad.right;
  const usableHeight = height - pad.top - pad.bottom;
  const step = usableWidth / visible.length;
  const y = (price: number) => pad.top + ((max - price) / (max - min)) * usableHeight;
  const average = visible.map((_, index) => visible.slice(Math.max(0, index - 4), index + 1).reduce((sum, bar) => sum + bar[3], 0) / Math.min(index + 1, 5));
  const maPoints = average.map((value, index) => `${pad.left + step * index + step / 2},${y(value)}`).join(' ');
  const latest = visible.at(-1)?.[3] ?? 0;

  return <svg className="terminal-chart" viewBox={`0 0 ${width} ${height}`} role="img" aria-label={`${symbol.name} 固定行情演示 K 线图`}>
    {[0, .2, .4, .6, .8, 1].map((fraction) => <line key={fraction} x1={pad.left} x2={width - pad.right} y1={pad.top + usableHeight * fraction} y2={pad.top + usableHeight * fraction} className="terminal-chart__grid" />)}
    {[0, .25, .5, .75, 1].map((fraction) => <text key={fraction} x={width - pad.right + 10} y={pad.top + usableHeight * fraction + 4} className="terminal-chart__axis">{(max - (max - min) * fraction).toFixed(2)}</text>)}
    {visible.map((bar, index) => {
      const [open, high, low, close] = bar;
      const candleX = pad.left + step * index + step / 2;
      const up = close >= open;
      const color = up ? '#0fedbe' : '#ff383c';
      const top = y(Math.max(open, close));
      const bottom = y(Math.min(open, close));
      return <g key={`${symbol.code}-${index}`}><line x1={candleX} x2={candleX} y1={y(high)} y2={y(low)} stroke={color} strokeWidth="1.4" /><rect x={candleX - Math.max(2.5, step * .25)} y={top} width={Math.max(5, step * .5)} height={Math.max(2, bottom - top)} rx="1" fill={color} /></g>;
    })}
    <polyline points={maPoints} fill="none" stroke="#7f9bca" strokeWidth="2" strokeLinejoin="round" />
    <line x1={pad.left} x2={width - pad.right} y1={y(latest)} y2={y(latest)} className="terminal-chart__quote-line" />
    <rect x={width - pad.right + 4} y={y(latest) - 11} width="58" height="21" rx="3" className="terminal-chart__quote-box" /><text x={width - pad.right + 33} y={y(latest) + 4} textAnchor="middle" className="terminal-chart__quote-text">{latest.toFixed(2)}</text>
    <line x1={pad.left} x2={width - pad.right} y1={y(748)} y2={y(748)} className="terminal-chart__stop-line" /><text x={pad.left + 8} y={y(748) - 7} className="terminal-chart__stop-text">SL · 748.00</text>
    {crosshair && <g className="terminal-chart__crosshair"><line x1={width * .56} x2={width * .56} y1={pad.top} y2={height - pad.bottom} /><line x1={pad.left} x2={width - pad.right} y1={height * .46} y2={height * .46} /><circle cx={width * .56} cy={height * .46} r="4" /></g>}
    <text x={pad.left} y={height - 12} className="terminal-chart__axis">09:30</text><text x={width * .43} y={height - 12} className="terminal-chart__axis">11:30</text><text x={width * .73} y={height - 12} className="terminal-chart__axis">14:30</text>
  </svg>;
}

export default function TradingTerminalPage() {
  const [selectedCode, setSelectedCode] = useState(terminalSymbols[0].code);
  const [volume, setVolume] = useState(100);
  const [stopLoss, setStopLoss] = useState('748.00');
  const [takeProfit, setTakeProfit] = useState('790.00');
  const [side, setSide] = useState<'BUY' | 'SELL'>('BUY');
  const [tab, setTab] = useState<keyof typeof terminalRows>('交易');
  const [timeframe, setTimeframe] = useState('M15');
  const [chartZoom, setChartZoom] = useState(1);
  const [crosshair, setCrosshair] = useState(false);
  const [notice, setNotice] = useState('准备就绪：本地 fixture 已加载，未连接 Broker。');
  const selected = useMemo(() => terminalSymbols.find((item) => item.code === selectedCode) ?? terminalSymbols[0], [selectedCode]);
  const risk = Math.abs((side === 'BUY' ? selected.ask : selected.bid) - Number(stopLoss || 0)) * volume;

  const adjustVolume = (delta: number) => setVolume((value) => Math.max(100, value + delta));
  const createDemoIntent = (nextSide: 'BUY' | 'SELL') => {
    setSide(nextSide);
    setNotice(stopLoss ? `本地演示意图：${nextSide} ${selected.code} · ${volume} 股；未创建订单。` : '请先填写必填止损价格；未创建订单。');
  };

  return <section className="terminal-page">
    <header className="terminal-header">
      <div className="terminal-header__brand"><span className="demo-tag">PAPER TERMINAL</span><strong>MT5-style workspace</strong><span>local fixture · no broker connection</span></div>
      <div className="terminal-account"><span><i className="status-dot status-dot--success" /> Paper-001</span><span>余额 <strong>¥1,000,000.00</strong></span><span>净值 <strong>¥1,001,543.00</strong></span><span>风险预算 <strong>¥48,457.00</strong></span><button type="button" className="terminal-icon-button" aria-label="终端设置"><Settings2 size={15} /></button></div>
    </header>
    <div className="terminal-toolbar"><div className="terminal-toolbar__group"><button type="button" className="terminal-tool is-active"><Crosshair size={14} /> New order</button><button type="button" className="terminal-tool" onClick={() => setCrosshair((value) => !value)}><Crosshair size={14} /> 十字线</button><button type="button" className="terminal-tool"><SlidersHorizontal size={14} /> 指标</button></div><div className="terminal-toolbar__group"><button type="button" className="terminal-icon-button" onClick={() => setChartZoom((value) => Math.max(.7, value - .2))} aria-label="缩小图表"><ZoomOut size={15} /></button><button type="button" className="terminal-icon-button" onClick={() => setChartZoom((value) => Math.min(1.6, value + .2))} aria-label="放大图表"><ZoomIn size={15} /></button></div></div>
    <div className="terminal-grid">
      <aside className="terminal-panel terminal-watchlist"><div className="terminal-panel__title"><span>Market Watch</span><button type="button" className="terminal-icon-button" aria-label="展开品种"><Plus size={15} /></button></div><div className="terminal-watchlist__columns"><span>品种</span><span>Bid</span><span>Ask</span></div><div className="terminal-symbol-list">{terminalSymbols.map((item) => <button key={item.code} type="button" className={`terminal-symbol${item.code === selected.code ? ' is-selected' : ''} ${item.className ?? ''}`} onClick={() => { setSelectedCode(item.code); setNotice(`已切换本地视图：${item.code}，报价不会更新。`); }}><span><strong>{item.code}</strong><small>{item.name}</small></span><span>{item.bid.toFixed(item.bid < 10 ? 4 : 2)}</span><span>{item.ask.toFixed(item.ask < 10 ? 4 : 2)}</span><em>{item.change > 0 ? '+' : ''}{item.change.toFixed(2)}%</em></button>)}</div><div className="terminal-watchlist__footer"><ShieldCheck size={14} /> 静态报价 · 无实时订阅</div></aside>
      <main className="terminal-chart-panel"><div className="terminal-chart-panel__header"><div><strong>{selected.name}</strong><span>{selected.code} · SSE · Paper fixture</span></div><div className="terminal-timeframes">{['M1', 'M5', 'M15', 'H1', 'D1'].map((item) => <button key={item} type="button" className={timeframe === item ? 'is-active' : ''} onClick={() => setTimeframe(item)}>{item}</button>)}</div></div><div className="terminal-quote-strip"><span>O <strong>776.20</strong></span><span>H <strong>782.36</strong></span><span>L <strong>772.84</strong></span><span>C <strong>{selected.ask.toFixed(2)}</strong></span><span className="is-up">+0.78%</span></div><TerminalChart symbol={selected} chartZoom={chartZoom} crosshair={crosshair} /><div className="terminal-chart-panel__footer"><span><i /> EMA(20) 761.36</span><span><i className="is-stop" /> 必填止损参考线 748.00</span><span>snapshot · 9f82…d71a</span></div></main>
      <aside className="terminal-panel terminal-ticket"><div className="terminal-panel__title"><span>Order ticket</span><span className="status-chip status-chip--warning">演示</span></div><div className="terminal-ticket__symbol"><strong>{selected.code}</strong><button type="button" className="terminal-symbol-switch">限价 <ChevronDown size={14} /></button></div><div className="terminal-ticket__quote"><span>Bid <strong>{selected.bid.toFixed(2)}</strong></span><span>Ask <strong>{selected.ask.toFixed(2)}</strong></span></div><label className="terminal-field"><span>数量（股）</span><div className="terminal-stepper"><button type="button" onClick={() => adjustVolume(-100)} aria-label="减少数量"><Minus size={14} /></button><input value={volume} onChange={(event) => setVolume(Math.max(100, Number(event.target.value) || 100))} inputMode="numeric" aria-label="订单数量" /><button type="button" onClick={() => adjustVolume(100)} aria-label="增加数量"><Plus size={14} /></button></div></label><label className="terminal-field terminal-field--required"><span>止损价格 <b>必填</b></span><input value={stopLoss} onChange={(event) => setStopLoss(event.target.value)} inputMode="decimal" aria-label="止损价格" /></label><label className="terminal-field"><span>止盈价格 <small>可选</small></span><input value={takeProfit} onChange={(event) => setTakeProfit(event.target.value)} inputMode="decimal" aria-label="止盈价格" /></label><div className="terminal-risk"><span>估算最大风险</span><strong>¥{risk.toLocaleString('zh-CN', { maximumFractionDigits: 2 })}</strong><small>本地估算 · 非真实风控结果</small></div><div className="terminal-ticket__actions"><button type="button" className="terminal-order terminal-order--sell" onClick={() => createDemoIntent('SELL')}><ArrowDown size={16} /> SELL 演示</button><button type="button" className="terminal-order terminal-order--buy" onClick={() => createDemoIntent('BUY')}><ArrowUp size={16} /> BUY 演示</button></div><p className="terminal-ticket__disclaimer"><X size={13} /> 不创建、提交或发送任何订单</p></aside>
    </div>
    <section className="terminal-dock"><div className="terminal-dock__tabs">{(Object.keys(terminalRows) as (keyof typeof terminalRows)[]).map((item) => <button type="button" key={item} className={tab === item ? 'is-active' : ''} onClick={() => setTab(item)}>{item}<span>{terminalRows[item].length}</span></button>)}</div><div className="terminal-dock__notice"><Check size={14} /> {notice}</div><div className="terminal-table-wrap"><table className="terminal-table"><thead><tr><th>{tab === '日志' ? '时间' : '票据'}</th><th>{tab === '日志' ? '事件' : '品种'}</th><th>{tab === '日志' ? '状态' : '方向'}</th><th>{tab === '日志' ? '数量' : '数量'}</th><th>{tab === '日志' ? '对象' : '开仓价'}</th><th>{tab === '日志' ? '说明' : '现价'}</th><th>{tab === '日志' ? '—' : '浮动盈亏'}</th><th>状态</th></tr></thead><tbody>{terminalRows[tab].map((row) => <tr key={`${tab}-${row[0]}`}><td>{row[0]}</td><td>{row[1]}</td><td className={row[2] === 'BUY' || row[2] === 'LONG' || row[2] === 'OK' ? 'is-positive' : row[2] === 'SELL' ? 'is-negative' : ''}>{row[2]}</td><td>{row[3]}</td><td>{row[4]}</td><td>{row[5]}</td><td className={row[6].startsWith('+') ? 'is-positive' : ''}>{row[6]}</td><td><span className="terminal-state">{row[7]}</span></td></tr>)}</tbody></table></div></section>
  </section>;
}
