export type TradeSignalFixture = {
  signalId: string;
  runId: string;
  snapshotId: string;
  snapshotHash: string;
  instrumentId: string;
  instrumentSpecVersion: string;
  decisionPolicyVersion: string;
  strategyVersion: string;
  tradeAction: 'ENTER_LONG' | 'ENTER_SHORT';
  side: 'BUY' | 'SELL';
  positionEffect: 'AUTO';
  orderKind: 'LIMIT' | 'STOP';
  entryPrice: string;
  stopLossPrice: string | null;
  protectionMode: 'PRICE' | 'NO_STOP';
  takeProfits: string[];
  riskBudget: { amount: string; currency: string };
  confidence: number;
  expiresAt: string;
  status: 'tradeable' | 'review_required';
};

export type BacktestFixture = {
  featureSet: string;
  asOf: string;
  formula: string;
  range: string;
  equity: number[];
  cumulativeReturn: string;
  maxDrawdown: string;
  sharpe: string;
  winRate: string;
  signalScore: number;
  signalCopy: string;
  trades: Array<[string, string, string, string, string]>;
};

export type StrategyFixture = {
  id: string;
  name: string;
  version: string;
  description: string;
  assetScopes: string[];
  status: 'active' | 'review';
  lastTriggeredAt: string;
  signal: TradeSignalFixture;
  backtest: BacktestFixture;
};

export const demoStrategies: StrategyFixture[] = [
  {
    id: 'alpha-trend-vol-v1',
    name: '趋势波动率组合',
    version: 'v1.0.0',
    description: '在固定收盘快照上组合趋势与波动率特征，生成股票多头入场信号。',
    assetScopes: ['A 股', '日线'],
    status: 'active',
    lastTriggeredAt: '2026-07-30 15:00 UTC',
    signal: { signalId: '0198ab23-7a01-7000-8000-000000000001', runId: '0198ab23-7a02-7000-8000-000000000001', snapshotId: '0198ab23-7a03-7000-8000-000000000001', snapshotHash: '6dc1…4c9b', instrumentId: 'EQUITY:CN.SSE:600519', instrumentSpecVersion: '2026-08-01.1', decisionPolicyVersion: 'pa-v1', strategyVersion: 'alpha-trend-vol-v1', tradeAction: 'ENTER_LONG', side: 'BUY', positionEffect: 'AUTO', orderKind: 'LIMIT', entryPrice: '778.03', stopLossPrice: '748.00', protectionMode: 'PRICE', takeProfits: ['790.00'], riskBudget: { amount: '2000.00', currency: 'CNY' }, confidence: 68, expiresAt: '2026-07-30T08:00:00Z', status: 'tradeable' },
    backtest: { featureSet: 'feature_set 2026.07', asOf: '2026-07-30', formula: 'rank(ema(20) / close) · zscore(atr(14))', range: '2025.01 — 2026.07', equity: [100, 101, 100.5, 103, 104, 102.5, 105, 107, 106, 109, 111, 110, 114, 116, 115, 119, 121, 123, 122, 126, 129], cumulativeReturn: '+29.0%', maxDrawdown: '-6.8%', sharpe: '1.42', winRate: '57.1%', signalScore: 68, signalCopy: 'EMA 趋势为正，ATR 处于中等区间，满足固定 as-of 边界内的演示条件。', trades: [['2026-07-08', 'BUY', '742.20', '768.10', 'next open'], ['2026-06-13', 'SELL', '755.60', '746.40', 'next open'], ['2026-05-26', 'BUY', '719.80', '734.50', 'next open']] },
  },
  {
    id: 'fx-breakout-4h-v1',
    name: '外汇区间突破',
    version: 'v0.3.2',
    description: '根据四小时收盘区间和波动阈值，生成外汇突破入场信号。',
    assetScopes: ['外汇', '4H'],
    status: 'active',
    lastTriggeredAt: '2026-07-31 08:00 UTC',
    signal: { signalId: '0198ab23-7b01-7000-8000-000000000001', runId: '0198ab23-7b02-7000-8000-000000000001', snapshotId: '0198ab23-7b03-7000-8000-000000000001', snapshotHash: 'fa82…1e0d', instrumentId: 'FX:OTC:USD/CNH', instrumentSpecVersion: '2026-08-01.2', decisionPolicyVersion: 'pa-v1', strategyVersion: 'fx-breakout-4h-v1', tradeAction: 'ENTER_LONG', side: 'BUY', positionEffect: 'AUTO', orderKind: 'STOP', entryPrice: '7.1845', stopLossPrice: '7.1600', protectionMode: 'PRICE', takeProfits: ['7.2200'], riskBudget: { amount: '1500.00', currency: 'CNY' }, confidence: 61, expiresAt: '2026-07-31T12:00:00Z', status: 'tradeable' },
    backtest: { featureSet: 'feature_set fx-2026.07', asOf: '2026-07-31', formula: 'breakout(high(20)) · atr(14) < percentile(atr(14), 80)', range: '2025.02 — 2026.07', equity: [100, 99, 101, 102, 101, 104, 106, 105, 107, 108, 110, 109, 112, 114, 113, 117, 116, 120, 121, 123, 125], cumulativeReturn: '+25.0%', maxDrawdown: '-5.4%', sharpe: '1.36', winRate: '54.8%', signalScore: 61, signalCopy: '价格突破已收盘区间上沿，波动率仍在策略允许范围内，等待下一根周期确认。', trades: [['2026-07-16', 'BUY', '7.1680', '7.1935', 'next open'], ['2026-06-28', 'SELL', '7.2050', '7.1840', 'next open'], ['2026-05-09', 'BUY', '7.1420', '7.1705', 'next open']] },
  },
  {
    id: 'index-mean-revert-v1',
    name: '股指均值回归',
    version: 'v0.8.0',
    description: '针对股指期货的日内偏离与成交量变化生成反转候选信号。',
    assetScopes: ['期货', '15m'],
    status: 'review',
    lastTriggeredAt: '2026-07-31 07:45 UTC',
    signal: { signalId: '0198ab23-7c01-7000-8000-000000000001', runId: '0198ab23-7c02-7000-8000-000000000001', snapshotId: '0198ab23-7c03-7000-8000-000000000001', snapshotHash: '9b27…7aa1', instrumentId: 'FUTURE:CN.CFFEX:IF2608', instrumentSpecVersion: '2026-08-01.1', decisionPolicyVersion: 'pa-v1', strategyVersion: 'index-mean-revert-v1', tradeAction: 'ENTER_SHORT', side: 'SELL', positionEffect: 'AUTO', orderKind: 'LIMIT', entryPrice: '4062.60', stopLossPrice: null, protectionMode: 'NO_STOP', takeProfits: [], riskBudget: { amount: '3000.00', currency: 'CNY' }, confidence: 52, expiresAt: '2026-07-31T09:00:00Z', status: 'review_required' },
    backtest: { featureSet: 'feature_set futures-2026.07', asOf: '2026-07-31', formula: 'zscore(vwap - close) · volume_ratio(20)', range: '2025.03 — 2026.07', equity: [100, 102, 101, 103, 102, 105, 104, 106, 108, 107, 109, 110, 108, 111, 113, 112, 115, 114, 116, 118, 119], cumulativeReturn: '+19.0%', maxDrawdown: '-7.2%', sharpe: '1.18', winRate: '53.2%', signalScore: 52, signalCopy: '均值偏离满足候选条件，但该信号使用 NO_STOP 保护语义，必须进入无保护仓位审批路径。', trades: [['2026-07-22', 'SELL', '4,088.0', '4,061.4', 'next open'], ['2026-06-19', 'BUY', '4,012.8', '4,045.2', 'next open'], ['2026-05-30', 'SELL', '4,142.0', '4,103.6', 'next open']] },
  },
];
