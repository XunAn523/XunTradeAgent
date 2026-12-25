import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { BrowserRouter } from 'react-router-dom';
import App from './App';
// Keep the established global cascade while JavaScript routes load on demand.
import './pages/pages.css';
import './pages/research-workbench.css';
import './pages/research-data-actions.css';
import './pages/market-terminal.css';
import './pages/research.css';
import './components/trading/paper.css';
import './pages/strategy.css';
import './design-system/tokens.css';
import './styles/globals.css';
import './styles/terminal-theme.css';
import './styles/theme.css';
import './styles/viewport.css';
import './styles/viewport-operations.css';
import './styles/viewport-lab.css';
import './styles/viewport-research.css';
import './styles/viewport-charts.css';
import './styles/viewport-lists.css';
import './styles/scrollbars.css';

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <BrowserRouter>
      <App />
    </BrowserRouter>
  </StrictMode>,
);
