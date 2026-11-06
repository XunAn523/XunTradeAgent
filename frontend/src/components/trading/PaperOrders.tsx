import { useEffect, useRef, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { useTaskPolling } from '../../hooks/useTaskPolling';
import { commandJson, requestJson } from '../../services/http';
import type { TradingOrder } from '../../services/tradingApi';

const loadOrders = (_key: string, signal: AbortSignal) => requestJson<{ orders: TradingOrder[] }>('/v1/trading/orders', { signal });
const ongoing = () => false;
export default function PaperOrders() {
  const [params] = useSearchParams();
  const [busy, setBusy] = useState<string | null>(null);
  const [notice, setNotice] = useState('委托、成交量和费用均由 Paper 账本返回。');
  const command = useRef<AbortController | null>(null);
  const orders = useTaskPolling('paper-orders', loadOrders, ongoing);
  const requested = params.get('order');
  const visible = requested ? orders.value?.orders.filter((order) => order.order_id === requested) : orders.value?.orders;
  useEffect(() => () => command.current?.abort(), []);
  const cancel = async (id: string) => {
    if (busy) return;
    command.current?.abort(); const controller = new AbortController(); command.current = controller; setBusy(id);
    try {
      await commandJson(`/v1/trading/orders/${encodeURIComponent(id)}/cancel`, {}, controller.signal);
      if (!controller.signal.aborted) { orders.refresh(); setNotice('撤单已确认。已发生成交和流水保留。'); }
    } catch (error) { if (!controller.signal.aborted) setNotice(error instanceof Error ? error.message : '撤单失败'); }
    finally { if (!controller.signal.aborted) setBusy(null); }
  };
  return <section className="research-panel"><header><h3>订单与模拟审计</h3><button onClick={orders.refresh}>刷新订单</button></header>
    {orders.error && <p role="alert" className="research-error">{orders.error}</p>}
    {requested && <p>定位订单：{requested} · <Link to="/paper">查看全部 Paper 订单</Link></p>}
    <div className="order-reader">{visible?.map((order) => <article className="order-card" key={order.order_id} data-testid={`paper-order-${order.order_id}`}>
      <div className="order-card__header"><div><span className="eyebrow">{order.order_id} · {order.broker_id}</span><h4>{order.instrument_id} · {order.side} · {order.order_type}</h4></div><strong>{order.status}</strong></div>
      <dl className="research-facts"><div><dt>委托 / 已成交数量</dt><dd>{order.quantity} / {order.filled_quantity ?? '—'}</dd></div><div><dt>累计费用</dt><dd>{order.total_fees ?? '—'}</dd></div><div><dt>报价 / 止损 / 止盈</dt><dd>{order.quote.price} / {order.stop_loss_price ?? 'null'} / {order.take_profit_price ?? 'null'}</dd></div><div><dt>来源</dt><dd>{order.source_type ?? '历史记录'}{order.source_type === 'STRATEGY' && order.source_id ? <> · <Link to={`/paper?signal=${order.source_id}&order=${order.order_id}`}>查看原策略信号</Link></> : order.source_id ? ` · ${order.source_id}` : ''}</dd></div></dl>
      <p>{order.message}</p><p>提交：{order.submitted_at} · 报价摘要：{order.quote.source_hash}</p>
      {['ACCEPTED', 'PARTIALLY_FILLED'].includes(order.status) && order.source_type !== 'PROTECTION' && <button disabled={busy !== null} onClick={() => void cancel(order.order_id)}>撤销剩余委托</button>}
    </article>)}</div>
    {orders.value && !visible?.length && <p>{requested ? '当前返回记录中未找到该订单。' : '暂无 Paper 订单。'}</p>}
    <p role="status" data-testid="paper-order-notice">{notice}</p>
  </section>;
}
