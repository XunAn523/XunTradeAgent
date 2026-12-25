import { ListOrdered, Rows3 } from 'lucide-react';
import TickHistory from './TickHistory';
import { useLayoutEffect, useRef, useState } from 'react';
import type { MarketOrderBook, MarketTradePrint, MarketTradeTape } from '../../services/marketApi';

const MIN_TRADE_ROW_HEIGHT = 18;
const TRADE_TAPE_OVERSCAN = 3;

type TapeAnchor = { trade: MarketTradePrint; index: number; fraction: number };

function anchorIndex(trades: MarketTradePrint[], anchor: TapeAnchor) {
  const matches = (row: MarketTradePrint) => row.sequence === anchor.trade.sequence && row.observed_at === anchor.trade.observed_at;
  if (trades[anchor.index] && matches(trades[anchor.index])) return anchor.index;
  const index = trades.findIndex(matches);
  if (index >= 0) return index;
  // The feed can evict old prints or renumber its recent window.
  const time = Date.parse(anchor.trade.observed_at);
  let nearest = 0;
  let distance = Infinity;
  trades.forEach((trade, i) => {
    const delta = Math.abs(Date.parse(trade.observed_at) - time);
    if (delta < distance) { nearest = i; distance = delta; }
  });
  return nearest;
}

type Props = {
  instrument: string;
  source: string;
  canTradeTick: boolean;
  orderBook: MarketOrderBook | null;
  orderBookLoading: boolean;
  orderBookMessage: string;
  tradeTape: MarketTradeTape | null;
  tradeTapeLoading: boolean;
  tradeTapeMessage: string;
  quoteCurrency: string | null;
  volumeUnit: string | null;
};

function formatDecimal(value: string | null, quoteCurrency: string | null) {
  if (value === null) return '—';
  const numeric = Number(value);
  if (!Number.isFinite(numeric)) return '—';
  const fractionDigits = quoteCurrency === 'JPY' ? 3 : 2;
  return numeric.toLocaleString('zh-CN', {
    minimumFractionDigits: fractionDigits,
    maximumFractionDigits: Math.max(fractionDigits, 5),
  });
}

function formatQuantity(value: string | null, unit: string | null) {
  if (value === null) return '—';
  const numeric = Number(value);
  if (!Number.isFinite(numeric)) return '—';
  return `${numeric.toLocaleString('zh-CN', { maximumFractionDigits: 2 })}${unit ? ` ${unit}` : ''}`;
}

function timestamp(value: string) {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return '—';
  return date.toLocaleTimeString('zh-CN', { hour12: false });
}

function statusLabel(status: 'LIVE' | 'LAST_VALID_SNAPSHOT' | undefined, loading: boolean) {
  if (loading) return '同步中';
  if (status === 'LAST_VALID_SNAPSHOT') return '最近有效快照';
  if (status === 'LIVE') return '来源快照';
  return '等待标的';
}

export default function MarketDepthTapePanel({
  instrument, source, canTradeTick,
  orderBook,
  orderBookLoading,
  orderBookMessage,
  tradeTape,
  tradeTapeLoading,
  tradeTapeMessage,
  quoteCurrency,
  volumeUnit: originalUnit,
}: Props) {
  const volumeUnit = source === 'eastmoney_public' ? '源单位' : originalUnit;
  const [history, setHistory] = useState(!canTradeTick);
  const asks = [...(orderBook?.asks ?? [])].sort((left, right) => right.level - left.level);
  const bids = [...(orderBook?.bids ?? [])].sort((left, right) => left.level - right.level);
  const hasDepth = asks.length > 0 || bids.length > 0;
  // The Market Canvas requests a bounded recent-history page. Keep every
  // provider-returned print in that page so the terminal tape can scroll.
  const trades = tradeTape?.trades ?? [];
  const tradeRowsRef = useRef<HTMLDivElement | null>(null);
  // The parent keys this panel by source and instrument. A null anchor means
  // follow the latest print. Keep a manual anchor through temporary resizes.
  const anchorRef = useRef<TapeAnchor | null>(null);
  const restoredTop = useRef<number | null>(null);
  const [firstVisibleIndex, setFirstVisibleIndex] = useState(0);
  const [viewportHeight, setViewportHeight] = useState(0);
  const visibleRowCount = Math.max(1, Math.floor(viewportHeight / MIN_TRADE_ROW_HEIGHT));
  // Distribute the remaining pixels so a bottom-aligned tape has no cut-off first row.
  const rowHeight = viewportHeight / visibleRowCount || MIN_TRADE_ROW_HEIGHT;
  const renderStart = Math.max(0, firstVisibleIndex - TRADE_TAPE_OVERSCAN);
  const renderEnd = Math.min(trades.length, firstVisibleIndex + visibleRowCount + TRADE_TAPE_OVERSCAN);

  useLayoutEffect(() => {
    const rows = tradeRowsRef.current;
    if (!rows) return;
    const measure = () => {
      setViewportHeight(rows.clientHeight);
      rows.parentElement?.style.setProperty('--tape-gutter', `${rows.offsetWidth - rows.clientWidth}px`);
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(rows);
    return () => observer.disconnect();
  }, [history, Boolean(trades.length)]);

  useLayoutEffect(() => {
    const rows = tradeRowsRef.current;
    if (!rows) return;
    const anchor = anchorRef.current;
    rows.scrollTop = anchor ? (anchorIndex(trades, anchor) + anchor.fraction) * rowHeight : rows.scrollHeight;
    restoredTop.current = rows.scrollTop;
    setFirstVisibleIndex(Math.floor(rows.scrollTop / rowHeight));
  }, [history, tradeTape?.trades, rowHeight, viewportHeight]);

  const handleTapeScroll = () => {
    const rows = tradeRowsRef.current;
    // A resize can clamp scrollTop and fire a scroll event before the observer
    // commits the new row geometry. That is not a request to stop following.
    if (!rows || rows.clientHeight !== viewportHeight || rows.scrollTop === restoredTop.current) return;
    restoredTop.current = null;
    const position = Math.max(0, rows.scrollTop / rowHeight);
    const index = Math.floor(position);
    setFirstVisibleIndex(index);
    anchorRef.current = rows.scrollHeight - rows.clientHeight - rows.scrollTop <= 2 || !trades[index]
      ? null : { trade: trades[index], index, fraction: position - index };
  };

  return <div className="market-depth-tape-panel">
    <section className="market-side-panel market-side-panel--depth" aria-label="实时盘口" tabIndex={0}>
      <header>
        <span><ListOrdered size={14} /> 盘口</span>
        <small className={orderBook?.snapshot_status === 'LAST_VALID_SNAPSHOT' ? 'is-snapshot' : ''}>{statusLabel(orderBook?.snapshot_status, orderBookLoading)}</small>
      </header>
      {hasDepth ? <div className="market-depth-grid">
        <div className="market-depth-grid__head"><span>档位</span><span>价格</span><span>数量</span></div>
        <div className="market-depth-grid__side market-depth-grid__side--ask">
          {asks.map((level) => <div key={`ask-${level.level}`}><span>卖{level.level}</span><strong>{formatDecimal(level.price, quoteCurrency)}</strong><span>{formatQuantity(level.quantity, volumeUnit)}</span></div>)}
        </div>
        <div className="market-depth-grid__last" aria-label="盘口快照最新价"><span>LAST</span><strong>{formatDecimal(orderBook?.last_price ?? null, quoteCurrency)}</strong><small>{orderBook?.last_price == null ? '来源未返回' : '快照价'}</small></div>
        <div className="market-depth-grid__side market-depth-grid__side--bid">
          {bids.map((level) => <div key={`bid-${level.level}`}><span>买{level.level}</span><strong>{formatDecimal(level.price, quoteCurrency)}</strong><span>{formatQuantity(level.quantity, volumeUnit)}</span></div>)}
        </div>
      </div> : <p className="market-side-panel__state">{orderBookMessage}</p>}
      <footer>{orderBook ? `${timestamp(orderBook.observed_at)} · 延迟 ${orderBook.provider_latency_ms} ms · 仅展示` : '不使用模拟盘口数据'}</footer>
    </section>

    <section className="market-side-panel market-side-panel--tape" aria-label="逐笔成交">
      <header>
        <span><Rows3 size={14} /> {history ? 'Tick 历史' : '成交明细'}</span>
        {canTradeTick && <button type="button" className="tick-tab" onClick={() => setHistory(v => !v)}>{history ? '返回明细' : '报价 / 成交历史'}</button>}
      </header>
      {history ? <TickHistory source={source} instrument={instrument} initial="quote" /> : <>
      {trades.length ? <div className="market-trade-tape">
        <div className="market-trade-tape__head"><span>时间</span><span>价格</span><span>数量</span><span>方向</span></div>
        <div ref={tradeRowsRef} className="market-trade-tape__rows" onScroll={handleTapeScroll}
          tabIndex={0} role="region" aria-label="成交明细列表">
          <div className="market-trade-tape__virtual-space" style={{ height: trades.length * rowHeight }}>
            <div className="market-trade-tape__virtual-window" style={{ transform: `translateY(${renderStart * rowHeight}px)` }}>
              {trades.slice(renderStart, renderEnd).map((trade) => <div key={`${trade.observed_at}-${trade.sequence}`} style={{ height: rowHeight }} className={`market-trade-tape__row market-trade-tape__row--${trade.side.toLowerCase()}`}>
                <time>{timestamp(trade.observed_at)}</time><strong>{formatDecimal(trade.price, quoteCurrency)}</strong><span title={formatQuantity(trade.quantity, volumeUnit)}>{formatQuantity(trade.quantity, volumeUnit)}</span><em>{trade.side === 'BUY' ? '买' : trade.side === 'SELL' ? '卖' : trade.side === 'NEUTRAL' ? '中性' : '未知'}</em>
              </div>)}
            </div>
          </div>
        </div>
      </div> : <p className="market-side-panel__state">{tradeTapeMessage}</p>}
      <footer>{tradeTape ? `${statusLabel(tradeTape.snapshot_status, tradeTapeLoading)} · ${timestamp(tradeTape.observed_at)} · 公开明细，可能聚合` : '未收到成交明细'}</footer>
      </>}
    </section>
  </div>;
}
