import { Navigate, Route, Routes } from 'react-router-dom';
import AppShell from './components/layout/AppShell';
import WorkspacePage from './pages/WorkspacePage';
import ResearchRunPage from './pages/ResearchRunPage';
import MarketCanvasPage from './pages/MarketCanvasPage';
import FactorBacktestPage from './pages/FactorBacktestPage';
import PaperTradingPage from './pages/PaperTradingPage';
import TradingTerminalPage from './pages/TradingTerminalPage';
import WatchlistPage from './pages/WatchlistPage';
import StrategyPage from './pages/StrategyPage';

export default function App() {
  return (
    <AppShell>
      <Routes>
        <Route path="/workspace" element={<WorkspacePage />} />
        <Route path="/watchlist" element={<WatchlistPage />} />
        <Route path="/research" element={<ResearchRunPage />} />
        <Route path="/strategies" element={<StrategyPage />} />
        <Route path="/market" element={<MarketCanvasPage />} />
        <Route path="/factors" element={<FactorBacktestPage />} />
        <Route path="/terminal" element={<TradingTerminalPage />} />
        <Route path="/paper" element={<PaperTradingPage />} />
        <Route path="*" element={<Navigate to="/workspace" replace />} />
      </Routes>
    </AppShell>
  );
}
