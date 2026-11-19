import { Fragment, type ReactNode, useState } from 'react';
import { BarChart3, Bot, ChartNoAxesCombined, FlaskConical, LayoutGrid, MoreHorizontal, Star, TrendingUp, Workflow } from 'lucide-react';
import { NavLink } from 'react-router-dom';
import './AppShell.css';

type AppShellProps = { children: ReactNode };

const navigation = [
  { to: '/workspace', label: '总览', icon: LayoutGrid, group: '核心', mobilePrimary: true },
  { to: '/market', label: '市场行情', icon: ChartNoAxesCombined, group: '数据与观察', mobilePrimary: true },
  { to: '/watchlist', label: '自选资产', icon: Star, group: '数据与观察' },
  { to: '/research', label: 'Agent 研究', icon: Bot, group: '研究与策略', mobilePrimary: true },
  { to: '/workflows', label: '量化工作流', icon: Workflow, group: '研究与策略' },
  { to: '/strategies', label: '自动化策略', icon: Workflow, group: '研究与策略' },
  { to: '/factors', label: '因子挖掘', icon: FlaskConical, group: '研究与策略' },
  { to: '/backtests', label: '回测', icon: BarChart3, group: '研究与策略' },
  { to: '/terminal', label: '交易终端', icon: TrendingUp, group: '交易', mobilePrimary: true },
  { to: '/paper', label: 'Paper 审计', icon: BarChart3, group: '交易' },
  { to: '/runtime', label: '运行与恢复', icon: Workflow, group: '运行' },
];

export default function AppShell({ children }: AppShellProps) {
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const shellClassName = 'app-shell app-shell--workspace-collapsed app-shell--context-collapsed';

  return (
    <div className={shellClassName}>
      <aside className="reference-rail" aria-label="主导航">
        <div className="reference-logo" aria-label="XunTrade Agent">XT</div>
        <nav className="reference-nav">
          {navigation.map(({ to, label, icon: Icon, group, mobilePrimary }, index) => (
            <Fragment key={to}>
              {index > 0 && navigation[index - 1].group !== group && <span className="reference-nav__group" aria-hidden="true"><span>{group}</span></span>}
              <NavLink
                to={to}
                className={({ isActive }) => `reference-nav__item${isActive ? ' is-active' : ''}${mobilePrimary ? ' reference-nav__item--mobile-primary' : ' reference-nav__item--mobile-secondary'}`}
                aria-label={label}
                title={label}
                onClick={() => setMobileMenuOpen(false)}
              >
                <Icon size={21} strokeWidth={2} />
                <span className="reference-nav__label">{label}</span>
              </NavLink>
            </Fragment>
          ))}
          <button className={`reference-nav__more${mobileMenuOpen ? ' is-active' : ''}`} type="button" aria-label="更多功能" aria-expanded={mobileMenuOpen} onClick={() => setMobileMenuOpen((value) => !value)}><MoreHorizontal size={21} /></button>
        </nav>
        {mobileMenuOpen && <div className="reference-mobile-menu" aria-label="更多功能">
          {navigation.filter((item) => !item.mobilePrimary).map(({ to, label, icon: Icon }) => <NavLink key={to} to={to} onClick={() => setMobileMenuOpen(false)}><Icon size={17} /><span>{label}</span></NavLink>)}
        </div>}
      </aside>

      <main className="app-main app-main--full">
        {import.meta.env.VITE_PAPER_SYNTHETIC_DATA === '1' && <p role="status" className="synthetic-data-banner">模拟数据 · 自有合成行情 · 仅 Paper 稳定性验证，结果不代表真实市场表现</p>}
        {children}
      </main>
    </div>
  );
}
