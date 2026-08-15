import { ListOrdered, Rows3 } from 'lucide-react';
import type { MarketOrderBook, MarketTradeTape } from '../../services/marketApi';

type Props = {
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
  const numeric = Number(value);
  if (!Number.isFinite(numeric)) return '—';
  const fractionDigits = quoteCurrency === 'JPY' ? 3 : 2;
  return numeric.toLocaleString('zh-CN', {
    minimumFractionDigits: fractionDigits,
    maximumFractionDigits: Math.max(fractionDigits, 5),
  });
}

function formatQuantity(value: string | null, unit: string | null) {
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
  if (status === 'LIVE') return '实时缓存';
  return '等待标的';
}

export default function MarketDepthTapePanel({
  orderBook,
  orderBookLoading,
  orderBookMessage,
  tradeTape,
  tradeTapeLoading,
  tradeTapeMessage,
  quoteCurrency,
  volumeUnit,
}: Props) {
  const asks = [...(orderBook?.asks ?? [])].sort((left, right) => right.level - left.level);
  const bids = [...(orderBook?.bids ?? [])].sort((left, right) => left.level - right.level);
  const hasDepth = asks.length > 0 || bids.length > 0;
  // The market tape is intentionally a bounded display window. The shared
  // collector requests 20 rows and this slice protects the UI if an older
  // cache entry or a future Provider returns more than requested.
  const trades = (tradeTape?.trades ?? []).slice(0, 20);

  return <div className="market-depth-tape-panel">
    <section className="market-side-panel market-side-panel--depth" aria-label="实时盘口">
      <header>
        <span><ListOrdered size={14} /> 盘口</span>
        <small className={orderBook?.snapshot_status === 'LAST_VALID_SNAPSHOT' ? 'is-snapshot' : ''}>{statusLabel(orderBook?.snapshot_status, orderBookLoading)}</small>
      </header>
      {hasDepth ? <div className="market-depth-grid">
        <div className="market-depth-grid__head"><span>档位</span><span>价格</span><span>数量</span></div>
        <div className="market-depth-grid__side market-depth-grid__side--ask">
          {asks.map((level) => <div key={`ask-${level.level}`}><span>卖{level.level}</span><strong>{formatDecimal(level.price, quoteCurrency)}</strong><span>{formatQuantity(level.quantity, volumeUnit)}</span></div>)}
        </div>
        <div className="market-depth-grid__last" aria-label="盘口快照最新价"><span>LAST</span><strong>{formatDecimal(orderBook?.last_price ?? null, quoteCurrency)}</strong><small>{orderBook?.last_price === null || orderBook?.last_price === undefined ? '来源未返回' : '实时价'}</small></div>
        <div className="market-depth-grid__side market-depth-grid__side--bid">
          {bids.map((level) => <div key={`bid-${level.level}`}><span>买{level.level}</span><strong>{formatDecimal(level.price, quoteCurrency)}</strong><span>{formatQuantity(level.quantity, volumeUnit)}</span></div>)}
        </div>
      </div> : <p className="market-side-panel__state">{orderBookMessage}</p>}
      <footer>{orderBook ? `${timestamp(orderBook.observed_at)} · 延迟 ${orderBook.provider_latency_ms} ms · 仅展示` : '不使用模拟盘口数据'}</footer>
    </section>

    <section className="market-side-panel market-side-panel--tape" aria-label="逐笔成交">
      <header>
        <span><Rows3 size={14} /> 逐笔成交</span>
        <small className={tradeTape?.snapshot_status === 'LAST_VALID_SNAPSHOT' ? 'is-snapshot' : ''}>{statusLabel(tradeTape?.snapshot_status, tradeTapeLoading)}</small>
      </header>
      {trades.length ? <div className="market-trade-tape">
        <div className="market-trade-tape__head"><span>时间</span><span>价格</span><span>数量</span><span>方向</span></div>
        <div className="market-trade-tape__rows">
          {trades.map((trade) => <div key={`${trade.observed_at}-${trade.sequence}`} className={`market-trade-tape__row market-trade-tape__row--${trade.side.toLowerCase()}`}>
            <time>{timestamp(trade.observed_at)}</time><strong>{formatDecimal(trade.price, quoteCurrency)}</strong><span>{formatQuantity(trade.quantity, volumeUnit)}</span><em>{trade.side === 'BUY' ? '买' : trade.side === 'SELL' ? '卖' : trade.side === 'NEUTRAL' ? '中性' : '未知'}</em>
          </div>)}
        </div>
      </div> : <p className="market-side-panel__state">{tradeTapeMessage}</p>}
      <footer>{tradeTape ? `${timestamp(tradeTape.observed_at)} · 延迟 ${tradeTape.provider_latency_ms} ms · 公共来源逐笔` : '仅在数据源声明 TICK 能力时展示'}</footer>
    </section>
  </div>;
}
