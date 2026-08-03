import { ArrowUpRight, Bot, CandlestickChart, ListChecks, ShieldCheck, TrendingUp } from 'lucide-react';
import { useNavigate } from 'react-router-dom';
import './pages.css';

const quickActions = [
  { to: '/market', title: '市场行情', eyebrow: 'MARKET DATA', description: '选择市场与 Provider，搜索标的并进入 K 线分析。', icon: CandlestickChart },
  { to: '/research', title: 'Agent 研究', eyebrow: 'AGENT RESEARCH', description: '进入带工作区、线程与决策过程的研究回合。', icon: Bot },
  { to: '/terminal', title: '交易终端', eyebrow: 'PAPER TERMINAL', description: '查看 MT5 风格的 Paper 交易终端与订单意图。', icon: TrendingUp },
];

export default function WorkspacePage() {
  const navigate = useNavigate();

  return <section className="page page--scroll overview-page">
    <header className="page-header">
      <div><span className="eyebrow">XUNTRADE AGENT · PRODUCT OVERVIEW</span><h2>交易研究总览</h2><p>聚合市场、研究、策略与 Paper 交易的关键运行状态。</p></div>
      <span className="demo-tag">LOCAL DEMO</span>
    </header>

    <section className="overview-hero">
      <div><span className="eyebrow">TODAY'S FLOW</span><h3>从观察到审计，保持一条连续的研究路径</h3><p>先查看市场与自选资产，再进入 Agent 研究、策略回测和 Paper 交易；工作区与研究线程只在 Agent 研究页面中出现。</p></div>
      <button className="primary-button" type="button" onClick={() => navigate('/research')}><Bot size={16} /> 进入 Agent 研究</button>
    </section>

    <section className="overview-section">
      <div className="section-heading"><span>继续工作</span><small>最常用的三个下一步；完整模块请使用左侧导航</small></div>
      <div className="overview-module-grid">{quickActions.map(({ to, title, eyebrow, description, icon: Icon }) => <button className="overview-module-card" key={to} type="button" onClick={() => navigate(to)}><span className="overview-module-card__icon"><Icon size={19} /></span><span className="overview-module-card__content"><small>{eyebrow}</small><strong>{title}</strong><span>{description}</span></span><ArrowUpRight className="overview-module-card__arrow" size={17} /></button>)}</div>
    </section>

    <section className="overview-section">
      <div className="section-heading"><span>运行概况</span><small>本地 fixture · 不执行真实交易</small></div>
      <div className="overview-status-grid">
        <article><span className="overview-status-grid__icon"><CandlestickChart size={17} /></span><div><small>市场数据</small><strong>A 股行情可查询</strong><p>按 Provider 拉取快照与 K 线数据。</p></div><span className="status-chip status-chip--success">data</span></article>
        <article><span className="overview-status-grid__icon"><Bot size={17} /></span><div><small>研究链路</small><strong>1 个演示研究回合</strong><p>研究工作区、决策与风险边界可审阅。</p></div><span className="status-chip status-chip--success">ready</span></article>
        <article><span className="overview-status-grid__icon"><ListChecks size={17} /></span><div><small>策略与回测</small><strong>3 个版本化策略</strong><p>策略信号与固定回测结果可追溯。</p></div><span className="status-chip status-chip--success">registry</span></article>
        <article><span className="overview-status-grid__icon"><ShieldCheck size={17} /></span><div><small>交易与审计</small><strong>仅 Paper 模拟</strong><p>订单意图、止损与审批全程不发送到 Broker。</p></div><span className="status-chip status-chip--warning">paper</span></article>
      </div>
    </section>
  </section>;
}
