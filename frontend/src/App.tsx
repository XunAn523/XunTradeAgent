import { lazy, Suspense } from 'react';
import { Navigate, Route, Routes, useLocation } from 'react-router-dom';
const AppShell = lazy(() => import('./components/layout/AppShell'));
const AcceptanceCenter = lazy(() => import('./components/AcceptanceCenter'));
const WorkspacePage = lazy(() => import('./pages/WorkspacePage'));
const ChatPage = lazy(() => import('./pages/ChatPage'));
const ResearchRunPage = lazy(() => import('./pages/ResearchRunPage'));
const MarketCanvasPage = lazy(() => import('./pages/MarketCanvasPage'));
const FactorMiningPage = lazy(() => import('./pages/FactorMiningPage'));
const BacktestPage = lazy(() => import('./pages/BacktestPage'));
const PaperTradingPage = lazy(() => import('./pages/PaperTradingPage'));
const TradingTerminalPage = lazy(() => import('./pages/TradingTerminalPage'));
const WatchlistPage = lazy(() => import('./pages/WatchlistPage'));
const StrategyPage = lazy(() => import('./pages/StrategyPage'));
const RuntimePage = lazy(() => import('./pages/RuntimePage'));
const WorkflowPage = lazy(() => import('./pages/WorkflowPage'));

export default function App() {
  const standalone = useLocation().pathname === '/acceptance';
  return (
    <Suspense fallback={<p role="status">正在加载页面…</p>}>
    {standalone ? <AcceptanceCenter /> :
    <AppShell>
      <Suspense fallback={<p role="status">正在加载页面…</p>}>
      <Routes>
        <Route path="/workspace" element={<WorkspacePage />} />
        <Route path="/watchlist" element={<WatchlistPage />} />
        <Route path="/research" element={<ResearchRunPage />} />
        <Route path="/chat" element={<ChatPage />} />
        <Route path="/strategies" element={<StrategyPage />} />
        <Route path="/market" element={<MarketCanvasPage />} />
        <Route path="/factors" element={<FactorMiningPage />} />
        <Route path="/backtests" element={<BacktestPage />} />
        <Route path="/backtest" element={<Navigate to="/backtests" replace />} />
        <Route path="/terminal" element={<TradingTerminalPage />} />
        <Route path="/paper" element={<PaperTradingPage />} />
        <Route path="/runtime" element={<RuntimePage />} />
        <Route path="/workflows" element={<WorkflowPage />} />
        <Route path="*" element={<Navigate to="/workspace" replace />} />
      </Routes>
      </Suspense>
    </AppShell>}
    </Suspense>
  );
}
