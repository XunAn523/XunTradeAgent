import { Fragment, type ReactNode, useState } from 'react';
import { BarChart3, Bot, ChartNoAxesCombined, ChevronLeft, ChevronRight, FlaskConical, LayoutGrid, MoreHorizontal, PanelRightOpen, Search, Settings2, ShieldCheck, Star, TrendingUp, UserRound, Workflow } from 'lucide-react';
import { NavLink, useLocation } from 'react-router-dom';
import { demoThreads, demoWorkspaces } from '../../demo/data';
import './AppShell.css';

type AppShellProps = { children: ReactNode };

const navigation = [
  { to: '/workspace', label: '总览', icon: LayoutGrid, group: '核心', mobilePrimary: true },
  { to: '/market', label: '市场行情', icon: ChartNoAxesCombined, group: '数据与观察', mobilePrimary: true },
  { to: '/watchlist', label: '自选资产', icon: Star, group: '数据与观察' },
  { to: '/research', label: 'Agent 研究', icon: Bot, group: '研究与策略', mobilePrimary: true },
  { to: '/strategies', label: '自动化策略', icon: Workflow, group: '研究与策略' },
  { to: '/factors', label: '因子与回测', icon: FlaskConical, group: '研究与策略' },
  { to: '/terminal', label: '交易终端', icon: TrendingUp, group: '交易', mobilePrimary: true },
  { to: '/paper', label: 'Paper 审计', icon: BarChart3, group: '交易' },
];

export default function AppShell({ children }: AppShellProps) {
  const [workspaceOpen, setWorkspaceOpen] = useState(true);
  const [contextOpen, setContextOpen] = useState(true);
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const location = useLocation();
  const usesResearchPanels = location.pathname.startsWith('/research');
  const shellClassName = `app-shell${usesResearchPanels ? ' app-shell--research' : ''} ${usesResearchPanels && workspaceOpen ? '' : 'app-shell--workspace-collapsed'} ${usesResearchPanels && contextOpen ? '' : 'app-shell--context-collapsed'}`;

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
        <button className="reference-avatar" type="button" aria-label="演示账户"><UserRound size={18} /></button>
      </aside>

      {usesResearchPanels && <aside className="workspace-panel" aria-label="工作区">
        <div className="workspace-panel__header">
          <div>
            <span className="eyebrow">AGENT RESEARCH</span>
            <h1>Agent 工作区</h1>
          </div>
          <button type="button" className="icon-button" aria-label="更多工作区操作"><MoreHorizontal size={18} /></button>
        </div>
        <label className="search-field"><Search size={16} /><input placeholder="搜索工作区" aria-label="搜索工作区" /></label>
        <p className="section-label">工作区</p>
        <div className="workspace-list">
          {demoWorkspaces.map((workspace, index) => (
            <button key={workspace.id} className={`workspace-item${index === 0 ? ' is-selected' : ''}`} type="button">
              <span className="workspace-item__mark">{workspace.name.slice(0, 1)}</span>
              <span><strong>{workspace.name}</strong><small>{workspace.subtitle}</small></span>
              <em>{workspace.updatedAt}</em>
            </button>
          ))}
        </div>
        <p className="section-label">研究线程</p>
        <div className="thread-list">
          {demoThreads.map((thread) => (
            <button key={thread.id} className={`thread-item${thread.active ? ' is-selected' : ''}`} type="button">
              <span className="thread-item__dot" />
              <span><strong>{thread.title}</strong><small>{thread.preview}</small></span>
              <time>{thread.time}</time>
            </button>
          ))}
        </div>
        <div className="workspace-panel__footer"><ShieldCheck size={15} /> 本地 fixture · 无服务端连接</div>
      </aside>}

      <main className={`app-main${usesResearchPanels ? '' : ' app-main--full'}`}><div className="app-main__topbar">{usesResearchPanels && <button type="button" className="topbar-toggle" onClick={() => setWorkspaceOpen((value) => !value)} aria-label="切换工作区面板">{workspaceOpen ? <ChevronLeft size={18} /> : <ChevronRight size={18} />}</button>}<span>XunTrade Agent · 本地演示环境</span>{usesResearchPanels && <button type="button" className="topbar-toggle context-toggle" onClick={() => setContextOpen((value) => !value)} aria-label="切换上下文面板"><PanelRightOpen size={18} /></button>}</div>{children}</main>

      {usesResearchPanels && <aside className="context-panel" aria-label="研究上下文">
        <div className="context-panel__header"><span>运行上下文</span><Settings2 size={17} /></div>
        <section className="context-card"><span className="status-dot status-dot--success" /> <strong>当前研究回合可审阅</strong><p>围绕贵州茅台日线快照生成本地 Paper 决策，不连接 Agent、行情或交易服务。</p></section>
        <section className="context-card"><p className="section-label">本回合上下文</p><dl><div><dt>标的</dt><dd>600519.SH · 1D</dd></div><div><dt>数据快照</dt><dd>已收盘</dd></div><div><dt>风险策略</dt><dd>人工审批</dd></div></dl></section>
        <section className="context-card context-card--muted"><p>这里仅放与当前研究回合直接相关的快照、风险与审批信息；页面级运行状态不在此重复展示。</p></section>
      </aside>}
    </div>
  );
}
