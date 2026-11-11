import { useEffect, useRef, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { useTaskPolling } from '../../hooks/useTaskPolling';
import { commandJson, requestJson } from '../../services/http';
import type { TradingOrder } from '../../services/tradingApi';

const loadOrders = (_key: string, signal: AbortSignal) => requestJson<{ orders: TradingOrder[] }>('/v1/trading/orders', { signal });
const ongoing = () => false;
export default function PaperOrders() {
  const [params] = useSearchParams();
  const [selectedId, setSelectedId] = useState('');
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
    <div className="research-table"><table><thead><tr><th>委托</th><th>标的 / 方向</th><th>数量 / 已成交</th><th>费用</th><th>状态</th><th>详情</th></tr></thead><tbody>{visible?.map(order => <tr key={order.order_id}><td title={order.order_id}>{order.order_id.slice(-8)}</td><td>{order.instrument_id} · {order.side}</td><td>{order.quantity} / {order.filled_quantity ?? '—'}</td><td>{order.total_fees ?? '—'}</td><td>{order.status}</td><td><button type="button" onClick={() => setSelectedId(order.order_id)}>查看委托 {order.order_id.slice(-8)}</button></td></tr>)}</tbody></table></div>
    {visible?.filter(order => order.order_id === (requested || selectedId)).map(order => <article className="order-card" key={order.order_id} data-testid={`paper-order-${order.order_id}`}>
      <header><h4>{order.instrument_id} · {order.side} · {order.order_type}</h4><strong>{order.status}</strong></header>
      <dl className="research-facts"><div><dt>委托 / 已成交数量</dt><dd>{order.quantity} / {order.filled_quantity ?? '—'}</dd></div><div><dt>累计费用</dt><dd>{order.total_fees ?? '—'}</dd></div><div><dt>报价 / 止损 / 止盈</dt><dd>{order.quote.price} / {order.stop_loss_price ?? '未设置'} / {order.take_profit_price ?? '未设置'}</dd></div></dl>
      <p>{order.message}</p><p>提交：{new Date(order.submitted_at).toLocaleString('zh-CN', {hour12:false})}</p>
      {order.source_type === 'STRATEGY' && order.source_id && <Link to={`/paper?signal=${order.source_id}&order=${order.order_id}`}>查看原策略信号</Link>}
      <details><summary>委托来源与数据证明</summary><p>{order.order_id} · {order.broker_id} · {order.source_type ?? '历史记录'} · {order.source_id}</p><p>{order.quote.source_hash}</p></details>
      {['ACCEPTED','PARTIALLY_FILLED'].includes(order.status) && order.source_type !== 'PROTECTION' && <button disabled={busy !== null} onClick={() => void cancel(order.order_id)}>撤销剩余委托</button>}
    </article>)}
    {orders.value && !visible?.length && <p>{requested ? '当前返回记录中未找到该订单。' : '暂无 Paper 订单。'}</p>}
    <p role="status" data-testid="paper-order-notice">{notice}</p>
  </section>;
}
