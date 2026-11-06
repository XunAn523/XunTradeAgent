import { ShieldCheck } from 'lucide-react';
import PaperAutomation from '../components/trading/PaperAutomation';
import PaperOrders from '../components/trading/PaperOrders';
import './pages.css';
import './research.css';
import '../components/trading/paper.css';

export default function PaperTradingPage() {
  return <section className="page page--scroll paper-page research-workspace"><header className="route-title"><h2>Paper 执行与审计</h2></header>
    <div className="paper-banner"><ShieldCheck size={19} /><span>模拟账户 · 已发布策略、执行绑定和委托分别追溯。</span></div>
    <PaperAutomation /><PaperOrders />
  </section>;
}
