import { ArrowUpRight, Bot, CandlestickChart, FlaskConical, ListChecks, ShieldCheck, Star, TrendingUp, Workflow } from 'lucide-react';
import { useNavigate } from 'react-router-dom';
import './pages.css';

const modules = [
  { to: '/watchlist', title: '自选资产', eyebrow: 'UNIVERSAL WATCHLIST', description: '统一查看 A 股、外汇、期货与美股的自选标的。', icon: Star },
  { to: '/research', title: 'Agent 研究', eyebrow: 'AGENT RESEARCH', description: '进入带工作区、线程与决策过程的研究回合。', icon: Bot },
  { to: '/strategies', title: '自动化策略', eyebrow: 'STRATEGY REGISTRY', description: '记录版本化策略与符合交易中台格式的 TradeSignal。', icon: Workflow },
  { to: '/terminal', title: '交易终端', eyebrow: 'PAPER TERMINAL', description: '查看 MT5 风格的 Paper 交易终端与订单意图。', icon: TrendingUp },
  { to: '/market', title: '市场行情', eyebrow: 'MARKET DATA', description: '按市场和数据来源分析统一行情快照、K 线与指标。', icon: CandlestickChart },
  { to: '/factors', title: '因子与回测', eyebrow: 'FACTOR LAB', description: '浏览因子公式、策略信号与回测结果。', icon: FlaskConical },
  { to: '/paper', title: 'Paper 审计', eyebrow: 'EXECUTION AUDIT', description: '追踪订单意图、风险预检与模拟成交链路。', icon: ListChecks },
];

export default function WorkspacePage() {
  const navigate = useNavigate();

  return <section className="page page--scroll overview-page">
    <header className="page-header">
      <div><span className="eyebrow">XUNTRADE AGENT · PRODUCT OVERVIEW</span><h2>交易研究总览</h2><p>从多市场观察、Agent 研究到 Paper 审计的统一导航入口。</p></div>
      <span className="demo-tag">LOCAL DEMO</span>
    </header>

    <section className="overview-hero">
      <div><span className="eyebrow">START HERE</span><h3>建立一条可观察、可审计的交易研究路径</h3><p>总览页面只提供产品导航和运行概况；工作区与研究线程仅在 Agent 研究页面中出现。</p></div>
      <button className="primary-button" type="button" onClick={() => navigate('/research')}><Bot size={16} /> 进入 Agent 研究</button>
    </section>

    <section className="overview-section">
      <div className="section-heading"><span>功能导航</span><small>选择一个功能模块继续</small></div>
      <div className="overview-module-grid">{modules.map(({ to, title, eyebrow, description, icon: Icon }) => <button className="overview-module-card" key={to} type="button" onClick={() => navigate(to)}><span className="overview-module-card__icon"><Icon size={19} /></span><span className="overview-module-card__content"><small>{eyebrow}</small><strong>{title}</strong><span>{description}</span></span><ArrowUpRight className="overview-module-card__arrow" size={17} /></button>)}</div>
    </section>

    <section className="overview-section">
      <div className="section-heading"><span>演示运行概况</span><small>本地 fixture · 未连接后端服务</small></div>
      <div className="overview-status-grid">
        <article><span className="overview-status-grid__icon"><CandlestickChart size={17} /></span><div><small>市场数据</small><strong>6 个跨市场标的</strong><p>统一资产标识与静态快照已加载。</p></div><span className="status-chip status-chip--success">fixture</span></article>
        <article><span className="overview-status-grid__icon"><Bot size={17} /></span><div><small>研究链路</small><strong>Agent 回合可演示</strong><p>Skill/MCP 轨迹使用本地可视化数据。</p></div><span className="status-chip status-chip--success">ready</span></article>
        <article><span className="overview-status-grid__icon"><ShieldCheck size={17} /></span><div><small>交易执行</small><strong>仅 Paper 模拟</strong><p>不创建、不发送真实订单或交易指令。</p></div><span className="status-chip status-chip--warning">paper</span></article>
      </div>
    </section>
  </section>;
}
