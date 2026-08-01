import { type ReactNode, useState } from 'react';
import { BarChart3, Bot, ChartNoAxesCombined, ChevronLeft, ChevronRight, FlaskConical, LayoutGrid, MoreHorizontal, PanelRightOpen, Search, Settings2, ShieldCheck, Star, TrendingUp, UserRound } from 'lucide-react';
import { NavLink, useLocation } from 'react-router-dom';
import { demoThreads, demoWorkspaces } from '../../demo/data';
import referenceLogo from '../../assets/images/langalpha-reference-logo.svg';
import './AppShell.css';

type AppShellProps = { children: ReactNode };

const navigation = [
  { to: '/workspace', label: '工作区', icon: LayoutGrid },
  { to: '/watchlist', label: '自选资产', icon: Star },
  { to: '/research', label: 'Agent 研究', icon: Bot },
  { to: '/terminal', label: '交易终端', icon: TrendingUp },
  { to: '/market', label: '市场画布', icon: ChartNoAxesCombined },
  { to: '/factors', label: '因子与回测', icon: FlaskConical },
  { to: '/paper', label: 'Paper 审计', icon: BarChart3 },
];

function routeLabel(pathname: string) {
  return navigation.find((item) => pathname.startsWith(item.to))?.label ?? '研究工作台';
}

export default function AppShell({ children }: AppShellProps) {
  const [workspaceOpen, setWorkspaceOpen] = useState(true);
  const [contextOpen, setContextOpen] = useState(true);
  const location = useLocation();

  return (
    <div className={`app-shell ${workspaceOpen ? '' : 'app-shell--workspace-collapsed'} ${contextOpen ? '' : 'app-shell--context-collapsed'}`}>
      <aside className="reference-rail" aria-label="主导航">
        <div className="reference-logo" aria-label="LangAlpha reference preview"><img src={referenceLogo} alt="LangAlpha" /></div>
        <nav className="reference-nav">
          {navigation.map(({ to, label, icon: Icon }) => (
            <NavLink key={to} to={to} className={({ isActive }) => `reference-nav__item${isActive ? ' is-active' : ''}`} aria-label={label} title={label}>
              <Icon size={21} strokeWidth={2} />
            </NavLink>
          ))}
        </nav>
        <button className="reference-avatar" type="button" aria-label="演示账户"><UserRound size={18} /></button>
      </aside>

      <aside className="workspace-panel" aria-label="工作区">
        <div className="workspace-panel__header">
          <div>
            <span className="eyebrow">REFERENCE PREVIEW</span>
            <h1>{routeLabel(location.pathname)}</h1>
          </div>
          <button type="button" className="icon-button" aria-label="更多工作区操作"><MoreHorizontal size={18} /></button>
        </div>
        <label className="search-field"><Search size={16} /><input placeholder="搜索工作区" aria-label="搜索工作区" /></label>
        <p className="section-label">WORKSPACES</p>
        <div className="workspace-list">
          {demoWorkspaces.map((workspace, index) => (
            <button key={workspace.id} className={`workspace-item${index === 0 ? ' is-selected' : ''}`} type="button">
              <span className="workspace-item__mark">{workspace.name.slice(0, 1)}</span>
              <span><strong>{workspace.name}</strong><small>{workspace.subtitle}</small></span>
              <em>{workspace.updatedAt}</em>
            </button>
          ))}
        </div>
        <p className="section-label">THREADS</p>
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
      </aside>

      <main className="app-main"><div className="app-main__topbar"><button type="button" className="topbar-toggle" onClick={() => setWorkspaceOpen((value) => !value)} aria-label="切换工作区面板">{workspaceOpen ? <ChevronLeft size={18} /> : <ChevronRight size={18} />}</button><span>LangAlpha visual baseline</span><button type="button" className="topbar-toggle" onClick={() => setContextOpen((value) => !value)} aria-label="切换上下文面板"><PanelRightOpen size={18} /></button></div>{children}</main>

      <aside className="context-panel" aria-label="研究上下文">
        <div className="context-panel__header"><span>Context</span><Settings2 size={17} /></div>
        <section className="context-card"><span className="status-dot status-dot--success" /> <strong>Static demo ready</strong><p>此区域复刻 LangAlpha 的上下文阅读面板。当前不连接任何 Agent、行情或交易服务。</p></section>
        <section className="context-card"><p className="section-label">VISUAL BASELINE</p><dl><div><dt>Theme</dt><dd>LangAlpha dark</dd></div><div><dt>Motion</dt><dd>160ms fade</dd></div><div><dt>Data</dt><dd>Local fixture</dd></div></dl></section>
        <section className="context-card context-card--muted"><p>阶段一只验证视觉、布局与本地交互；交易语义将在后续阶段替换。</p></section>
      </aside>
    </div>
  );
}
