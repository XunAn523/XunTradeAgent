import { useSearchParams } from 'react-router-dom';
import PaperAutomation from '../components/trading/PaperAutomation';
import PaperOrders from '../components/trading/PaperOrders';

export default function PaperTradingPage() {
  const [params, setParams] = useSearchParams();
  const view = params.get('signal') || params.get('order') ? 'audit' : params.get('view') ?? (params.get('strategy') && !params.get('binding') ? 'bindings' : 'running');
  const show = (nextView: string) => setParams(current => { const next = new URLSearchParams(current); next.set('view', nextView); next.delete('signal'); next.delete('order'); return next; });
  const syntheticUrl = import.meta.env.VITE_SYNTHETIC_PAPER_URL;
  return <section className="page page--scroll paper-page research-workspace"><header className="route-title"><h2>Paper 执行与审计</h2></header>
    <p className="paper-banner">模拟账户 · 当前实例的数据与独立合成 Paper 环境分别管理。</p>
    {syntheticUrl && <a href={syntheticUrl} target="_blank" rel="noreferrer">打开合成 Paper 环境（模拟数据）</a>}
    <nav className="research-actions" aria-label="Paper 视图">{[['running','运行'],['orders','委托'],['audit','审计'],['bindings','管理绑定']].map(([id,label]) => <button type="button" key={id} aria-pressed={view === id} onClick={() => show(id)}>{label}</button>)}</nav>
    <PaperAutomation view={view} />
    {(view === 'orders' || view === 'audit') && <PaperOrders />}
  </section>;
}
