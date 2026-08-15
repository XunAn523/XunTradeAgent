import { ShieldCheck } from 'lucide-react';
import { useEffect, useState } from 'react';
import { listTradingOrders, type TradingOrder } from '../services/tradingApi';
import './pages.css';

export default function PaperTradingPage() {
  const [orders, setOrders] = useState<TradingOrder[]>([]); const [notice, setNotice] = useState('正在读取 Paper Broker 的真实订单记录。');
  const refresh = async () => { try { const result = await listTradingOrders(); setOrders(result.orders); setNotice(`已读取 ${result.orders.length} 笔 Paper 订单；当前 Broker 不会访问外部券商。`); } catch (e) { setNotice(e instanceof Error ? e.message : '读取订单失败'); } }; useEffect(() => { void refresh(); }, []);
  return <section className="page page--scroll paper-page"><header className="route-title"><h2>订单意图与模拟审计</h2></header><div className="paper-banner"><ShieldCheck size={19} /><span><strong>Paper mode only.</strong> 所有保护字段、服务器报价和订单状态都由后端返回。</span></div><main className="order-reader">{orders.map((order) => <article className="order-card" key={order.order_id}><div className="order-card__header"><div><span className="eyebrow">{order.order_id} · {order.broker_id}</span><h3>{order.instrument_id} <span>{order.side} · {order.order_type}</span></h3></div><span className="status-chip status-chip--success">{order.status}</span></div><div className="price-grid"><div><span>服务器报价</span><strong>{order.quote.price}</strong></div><div className="price-grid__stop"><span>止损</span><strong>{order.stop_loss_price ?? 'null'}</strong></div><div><span>止盈</span><strong>{order.take_profit_price ?? '—'}</strong></div><div><span>数量</span><strong>{order.quantity}</strong></div></div><p>快照：{order.quote.source_hash}　提交：{new Date(order.submitted_at).toLocaleString()}</p><p>{order.message}</p></article>)}{!orders.length && <p className="research-empty-state">暂无 Paper 订单。请在交易终端使用服务器缓存行情提交订单。</p>}</main><p className="factor-mining-notice">{notice}</p></section>;
}
