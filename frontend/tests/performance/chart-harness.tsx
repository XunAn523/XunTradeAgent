import { createRoot } from 'react-dom/client';
import Chart from '../../src/components/charts/InteractiveCandlestickChart';
import type { CanonicalMarketBar } from '../../src/services/marketApi';
import '../../src/pages/pages.css';
import '../../src/pages/research-workbench.css';
import '../../src/pages/research-data-actions.css';
import '../../src/pages/market-terminal.css';
import '../../src/pages/research.css';
import '../../src/components/trading/paper.css';
import '../../src/pages/strategy.css';
import '../../src/design-system/tokens.css';
import '../../src/styles/globals.css';
import '../../src/styles/terminal-theme.css';

const bars: CanonicalMarketBar[] = Array.from({ length: 10000 }, (_, index) => {
  const price = 20 + index * .001 + Math.sin(index / 17) * .5;
  const time = Date.UTC(2025, 0, 1) + index * 60000;
  return { instrument_id: 'EQUITY:SSE:600519', timeframe: '1m', open_time: new Date(time).toISOString(), close_time: new Date(time + 60000).toISOString(),
    open: price.toFixed(2), high: (price + .1).toFixed(2), low: (price - .1).toFixed(2), close: (price + .03).toFixed(2), volume: String(1000 + index), turnover: null,
    price_currency: 'CNY', price_basis: 'LAST', volume_unit: 'SHARE', is_closed: true, revision: 1, quality_status: 'AVAILABLE', derived_from_timeframe: null,
    source: { provider_id: 'controlled_chart_fixture', provider_schema_version: 'v1', mapping_version: 'v1', transformer_version: 'v1' } };
});
for (const bar of bars) { Object.freeze(bar.source); Object.freeze(bar); }
Object.freeze(bars);
Object.assign(window, { chartBenchmark: { bars, serialized: JSON.stringify(bars) } });
createRoot(document.getElementById('root')!).render(<main style={{ padding: 12 }}><h1>10000 点受控图表</h1><Chart bars={bars} name="受控图表" symbol="600519" timeframe="1m" quoteCurrency="CNY" showIndicators /></main>);
