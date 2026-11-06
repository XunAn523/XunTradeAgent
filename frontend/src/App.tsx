import { lazy, Suspense } from 'react';
import { Navigate, Route, Routes } from 'react-router-dom';
import AppShell from './components/layout/AppShell';
import WorkspacePage from './pages/WorkspacePage';
import ResearchRunPage from './pages/ResearchRunPage';
import MarketCanvasPage from './pages/MarketCanvasPage';
import FactorMiningPage from './pages/FactorMiningPage';
import BacktestPage from './pages/BacktestPage';
import PaperTradingPage from './pages/PaperTradingPage';
import TradingTerminalPage from './pages/TradingTerminalPage';
import WatchlistPage from './pages/WatchlistPage';
import StrategyPage from './pages/StrategyPage';
const RuntimePage = lazy(() => import('./pages/RuntimePage'));

export default function App() {
  return (
    <AppShell>
      <Routes>
        <Route path="/workspace" element={<WorkspacePage />} />
        <Route path="/watchlist" element={<WatchlistPage />} />
        <Route path="/research" element={<ResearchRunPage />} />
        <Route path="/strategies" element={<StrategyPage />} />
        <Route path="/market" element={<MarketCanvasPage />} />
        <Route path="/factors" element={<FactorMiningPage />} />
        <Route path="/backtests" element={<BacktestPage />} />
        <Route path="/backtest" element={<Navigate to="/backtests" replace />} />
        <Route path="/terminal" element={<TradingTerminalPage />} />
        <Route path="/paper" element={<PaperTradingPage />} />
        <Route path="/runtime" element={<Suspense fallback={<p role="status">正在加载运行状态…</p>}><RuntimePage /></Suspense>} />
        <Route path="*" element={<Navigate to="/workspace" replace />} />
      </Routes>
    </AppShell>
  );
}
