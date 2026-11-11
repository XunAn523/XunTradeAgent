import { type ReactNode, useState } from 'react';
import { BarChart3, Bot, ChartNoAxesCombined, LayoutGrid, Menu, MoreHorizontal, Settings2, TrendingUp, Workflow } from 'lucide-react';
import { Link, NavLink, useLocation } from 'react-router-dom';
import './AppShell.css';
import './navigation.css';

const navigation = [
  { to: '/workspace', label: '工作台', icon: LayoutGrid, paths: ['/workspace'], mobile: true },
  { to: '/market', label: '行情', icon: ChartNoAxesCombined, paths: ['/market', '/watchlist'], mobile: true },
  { to: '/research', label: '研究', icon: Bot, paths: ['/research', '/factors'], mobile: true },
  { to: '/strategies', label: '策略', icon: Workflow, paths: ['/strategies', '/backtests', '/backtest'], mobile: true },
  { to: '/paper', label: 'Paper', icon: BarChart3, paths: ['/paper'], mobile: false },
  { to: '/terminal', label: '交易终端', icon: TrendingUp, paths: ['/terminal'], mobile: false },
];
const sections: Record<string, Array<[string, string]>> = {
  '/market': [['/market', '市场行情'], ['/watchlist', '自选资产']],
  '/research': [['/research', 'Agent 研究'], ['/factors', '因子研究']],
  '/strategies': [['/strategies', '策略库'], ['/backtests', '回测']],
};

export default function AppShell({ children }: { children: ReactNode }) {
  const { pathname } = useLocation();
  const [mobileOpen, setMobileOpen] = useState(false);
  const [compact, setCompact] = useState(() => { try { return localStorage.getItem('xuntrade.nav.compact') === '1'; } catch { return false; } });
  const group = navigation.find(item => item.paths.includes(pathname));
  const toggle = () => setCompact(current => { try { localStorage.setItem('xuntrade.nav.compact', current ? '0' : '1'); } catch { /* Optional layout preference. */ } return !current; });
  return <div className={`application-shell${compact ? ' application-shell--compact' : ''}`}>
    <aside className="application-rail" aria-label="主导航">
      <Link className="application-brand" to="/workspace" aria-label="XunTrade 工作台"><b>XT</b><span>XunTrade</span></Link>
      <button className="application-collapse" type="button" onClick={toggle} aria-label={compact ? '展开导航' : '收起导航'} aria-expanded={!compact}><Menu size={18} /></button>
      <nav className="application-navigation" aria-label="主要功能">
        {navigation.map(({ to, label, icon: Icon, paths, mobile }) => <Link key={to} to={to} title={label} aria-label={label}
          className={`application-nav-item${paths.includes(pathname) ? ' is-active' : ''}${mobile ? '' : ' application-nav-item--secondary'}`}
          aria-current={paths.includes(pathname) ? 'page' : undefined} onClick={() => setMobileOpen(false)}><Icon size={19} /><span>{label}</span></Link>)}
        <button className="application-more" type="button" aria-label="更多功能" aria-expanded={mobileOpen} onClick={() => setMobileOpen(value => !value)}><MoreHorizontal size={19} /><span>更多</span></button>
      </nav>
      <NavLink className="application-system application-nav-item" to="/runtime" aria-label="系统" onClick={() => setMobileOpen(false)}><Settings2 size={19} /><span>系统</span></NavLink>
      {mobileOpen && <nav className="application-mobile-menu" aria-label="更多功能">{navigation.filter(item => !item.mobile).map(item => <Link key={item.to} to={item.to} onClick={() => setMobileOpen(false)}>{item.label}</Link>)}<Link to="/runtime" onClick={() => setMobileOpen(false)}>系统</Link><button type="button" onClick={() => setMobileOpen(false)}>关闭</button></nav>}
    </aside>
    <main className="application-main app-main">
      {import.meta.env.VITE_PAPER_SYNTHETIC_DATA === '1' && <p role="status" className="synthetic-data-banner">模拟数据 · 自有合成行情 · 仅 Paper 稳定性验证，结果不代表真实市场表现</p>}
      {group && sections[group.to] && <nav className="workflow-navigation" aria-label={`${group.label}功能`}>{sections[group.to].map(([to, label]) => <NavLink key={to} to={to}>{label}</NavLink>)}</nav>}
      {children}
    </main>
  </div>;
}
