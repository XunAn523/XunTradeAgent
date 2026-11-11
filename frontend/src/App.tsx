import { lazy, Suspense } from 'react';
import { Navigate, Route, Routes, useLocation } from 'react-router-dom';
import AppShell from './components/layout/AppShell';
const WorkspacePage = lazy(() => import('./pages/WorkspacePage'));
const ResearchRunPage = lazy(() => import('./pages/ResearchRunPage'));
const MarketCanvasPage = lazy(() => import('./pages/MarketCanvasPage'));
const FactorMiningPage = lazy(() => import('./pages/FactorMiningPage'));
const BacktestPage = lazy(() => import('./pages/BacktestPage'));
const PaperTradingPage = lazy(() => import('./pages/PaperTradingPage'));
const TradingTerminalPage = lazy(() => import('./pages/TradingTerminalPage'));
const WatchlistPage = lazy(() => import('./pages/WatchlistPage'));
const StrategyPage = lazy(() => import('./pages/StrategyPage'));
const RuntimePage = lazy(() => import('./pages/RuntimePage'));

function BacktestAlias() {
  const { search } = useLocation();
  return <Navigate to={{ pathname: '/backtests', search }} replace />;
}

export default function App() {
  return (
    <AppShell>
      <Suspense fallback={<p role="status">正在加载页面…</p>}>
      <Routes>
        <Route path="/workspace" element={<WorkspacePage />} />
        <Route path="/watchlist" element={<WatchlistPage />} />
        <Route path="/research" element={<ResearchRunPage />} />
        <Route path="/strategies" element={<StrategyPage />} />
        <Route path="/market" element={<MarketCanvasPage />} />
        <Route path="/factors" element={<FactorMiningPage />} />
        <Route path="/backtests" element={<BacktestPage />} />
        <Route path="/backtest" element={<BacktestAlias />} />
        <Route path="/terminal" element={<TradingTerminalPage />} />
        <Route path="/paper" element={<PaperTradingPage />} />
        <Route path="/runtime" element={<RuntimePage />} />
        <Route path="*" element={<Navigate to="/workspace" replace />} />
      </Routes>
      </Suspense>
    </AppShell>
  );
}
