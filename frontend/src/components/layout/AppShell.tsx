import { Fragment, type ReactNode, useEffect, useRef, useState } from 'react';
import { MessagesSquare } from 'lucide-react';
import { BarChart3, Bot, ChartNoAxesCombined, FlaskConical, LayoutGrid, Moon, MoreHorizontal, Star, Sun, TrendingUp, Workflow } from 'lucide-react';
import { applyTheme, currentTheme, ThemeContext } from '../../design-system/theme';
import { NavLink } from 'react-router-dom';
import './AppShell.css';

type AppShellProps = { children: ReactNode };

const navigation = [
  { to: '/workspace', label: '总览', icon: LayoutGrid, group: '核心', mobilePrimary: true },
  { to: '/market', label: '市场行情', icon: ChartNoAxesCombined, group: '数据与观察', mobilePrimary: true },
  { to: '/watchlist', label: '自选资产', icon: Star, group: '数据与观察' },
  { to: '/chat', label: 'Agent 问答', icon: MessagesSquare, group: '研究与策略' },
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
  const shell = useRef<HTMLDivElement>(null);
  const more = useRef<HTMLButtonElement>(null);
  const menu = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const viewport = window.visualViewport;
    const desktop = window.matchMedia('(min-width: 768px)');
    const update = () => {
      const style = shell.current?.style;
      if (!style) return;
      // Native pinch zoom already pans the visual viewport. Only adapt to a keyboard or window resize.
      const unzoomed = viewport && viewport.scale === 1;
      style.setProperty('--visible-height', (unzoomed ? viewport.height : innerHeight) + 'px');
      style.setProperty('--visible-top', (unzoomed ? viewport.offsetTop : 0) + 'px');
      if (desktop.matches) setMobileMenuOpen(false);
    };
    update();
    window.addEventListener('resize', update);
    viewport?.addEventListener('resize', update);
    viewport?.addEventListener('scroll', update);
    return () => {
      window.removeEventListener('resize', update);
      viewport?.removeEventListener('resize', update);
      viewport?.removeEventListener('scroll', update);
    };
  }, []);

  useEffect(() => {
    if (!mobileMenuOpen) return;
    const dismiss = (event: Event) => {
      const target = event.target;
      if (target instanceof Node && !menu.current?.contains(target) && !more.current?.contains(target)) {
        setMobileMenuOpen(false);
      }
    };
    const escape = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return;
      setMobileMenuOpen(false);
      more.current?.focus({ preventScroll: true });
    };
    document.addEventListener('pointerdown', dismiss);
    document.addEventListener('focusin', dismiss);
    document.addEventListener('keydown', escape);
    return () => {
      document.removeEventListener('pointerdown', dismiss);
      document.removeEventListener('focusin', dismiss);
      document.removeEventListener('keydown', escape);
    };
  }, [mobileMenuOpen]);
  const [theme, setTheme] = useState(currentTheme);
  const light = theme === 'light';
  const switchLabel = light ? '切换到夜间模式' : '切换到日间模式';
  const switchTheme = () => {
    const next = light ? 'dark' : 'light';
    applyTheme(next);
    setTheme(next);
  };
  const shellClassName = 'app-shell app-shell--workspace-collapsed app-shell--context-collapsed';

  return (
    <div className={shellClassName} ref={shell}>
      <aside className="reference-rail" aria-label="主导航">
        <div className="reference-logo" aria-label="XunTrade Agent">XT</div>
        <button className="theme-toggle" type="button" aria-label={switchLabel} title={switchLabel} onClick={switchTheme}>
          {light ? <Moon size={18} /> : <Sun size={18} />}
          <span>{light ? '夜间模式' : '日间模式'}</span>
        </button>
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
          <button ref={more} className={`reference-nav__more${mobileMenuOpen ? ' is-active' : ''}`} type="button" aria-label="更多功能" aria-controls={mobileMenuOpen ? 'more-pages' : undefined} aria-expanded={mobileMenuOpen} onClick={() => setMobileMenuOpen((value) => !value)}><MoreHorizontal size={21} /></button>
        </nav>
        {mobileMenuOpen && <div ref={menu} id="more-pages" className="reference-mobile-menu" aria-label="更多功能">
          {navigation.filter((item) => !item.mobilePrimary).map(({ to, label, icon: Icon }) => <NavLink key={to} to={to} onClick={() => setMobileMenuOpen(false)}><Icon size={17} /><span>{label}</span></NavLink>)}
        </div>}
      </aside>

      <main className="app-main app-main--full">
        {import.meta.env.VITE_PAPER_SYNTHETIC_DATA === '1' && <p role="status" className="synthetic-data-banner">Paper 使用模拟数据，仅作稳定性验证。行情和研究数据以所选来源为准。</p>}
        <ThemeContext.Provider value={theme}>{children}</ThemeContext.Provider>
      </main>
    </div>
  );
}
