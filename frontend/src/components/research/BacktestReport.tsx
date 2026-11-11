import { useEffect, useMemo, useRef, useState } from 'react';
import AxisSeriesChart from '../charts/AxisSeriesChart';
import { downloadReplayReport, type ReplayReport } from '../../services/backtestApi';

export function numberText(value: unknown, percent = false) {
  if (value === null || value === undefined || value === '') return '—';
  const number = Number(value);
  return Number.isFinite(number) ? percent ? `${(number * 100).toFixed(2)}%` : number.toLocaleString('zh-CN', { maximumFractionDigits: 4 }) : '—';
}

const configLabels: Record<string, string> = {
  version: '成交规则版本', market: '市场模型', cash_precision: '金额单位', price_tick: '报价单位',
  quantity_step: '买入单位', maximum_order_quantity: '单笔数量上限', maximum_volume_participation: '成交量参与上限',
  contract_multiplier: '合约乘数', settlement_sessions: '交收会话数', commission_rate: '佣金率',
  minimum_commission: '最低佣金', sell_tax_rate: '卖出税率', slippage_bps: '滑点（bps）',
  initial_cash: '初始现金', price_limit_rate: '价格区间比例', annual_trading_sessions: '年内交易会话',
  session_minutes: '每会话分钟', fill_policy: '成交时点政策', protection_policy: '保护规则政策',
  fee_policy: '费用政策', order_policy: '委托与数量政策',
};

export default function BacktestReport({ report, hash, runId }: { report: ReplayReport; hash: string | null; runId: string }) {
  const [view, setView] = useState('summary');
  const [page, setPage] = useState(0);
  const [downloading, setDownloading] = useState(false);
  const [downloadError, setDownloadError] = useState('');
  const downloadController = useRef<AbortController | null>(null);
  useEffect(() => () => downloadController.current?.abort(), []);
  const series = useMemo(() => [{ id: 'equity', label: '资金权益', values: report.equity_curve, color: '#0fedbe' }], [report.equity_curve]);
  const download = async () => {
    const controller = new AbortController(); downloadController.current?.abort(); downloadController.current = controller;
    setDownloading(true); setDownloadError('');
    try {
      const blob = await downloadReplayReport(runId, controller.signal);
      if (controller.signal.aborted) return;
      const url = URL.createObjectURL(blob);
      const anchor = document.createElement('a');
      anchor.href = url; anchor.download = `backtest-${runId}.json`; anchor.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch (error) { if (!controller.signal.aborted) setDownloadError(error instanceof Error ? error.message : '下载失败'); }
    finally { if (!controller.signal.aborted) setDownloading(false); }
  };
  return <article className="research-report" aria-label="版本回测报告">
    <header><h3>完整回测报告</h3><button type="button" disabled={downloading} onClick={() => void download()}>{downloading ? '正在下载…' : '下载完整 JSON'}</button></header>
    {downloadError && <p className="research-error" role="alert">{downloadError}</p>}
    <p data-testid="replay-scope">{report.scope.interpretation === 'REPLAY_OF_ALREADY_EXPOSED_HOLDOUT' ? '原留出段复现 · 该区间已经使用，不是新的独立检验' : '探索回放 · 不作为独立样本外表现'}</p>
    {report.reproduction && <p>原成本报告复现：{report.reproduction.matched ? '逐项一致' : '不一致'} · 原执行器 {report.reproduction.original_engine}</p>}
    <nav className="research-actions" aria-label="回测报告视图">{[['summary', '摘要'], ['curve', '曲线'], ['trades', '交易'], ['rules', '数据与规则']].map(([id, label]) => <button type="button" key={id} aria-pressed={view === id} onClick={() => setView(id)}>{label}</button>)}</nav>
    {view === 'rules' && <dl className="research-facts">
      <div><dt>模式 / 固定修订</dt><dd>{report.request.mode === 'FACTOR' ? '因子' : '自定义策略'} / {report.request.revision}</dd></div>
      <div><dt>资源</dt><dd>{report.request.resource_id}</dd></div>
      <div><dt>快照</dt><dd>{report.snapshot.snapshot_id}</dd></div>
      <div><dt>快照 SHA-256</dt><dd>{report.snapshot.snapshot_hash}</dd></div>
      <div><dt>执行器 / 指标</dt><dd>{report.engine_version} / {String(report.metrics.metrics_version)}</dd></div>
      <div><dt>采样</dt><dd>{report.sampling.timeframe} · 每年 {report.sampling.annual_periods} 期</dd></div>
      <div><dt>报告 SHA-256</dt><dd>{hash ?? '—'}</dd></div>
    </dl>}
    {view === 'summary' && <div className="research-metrics">
      <div>初始权益<strong>{numberText(report.metrics.initial_equity)}</strong></div>
      <div>最终权益<strong>{numberText(report.metrics.final_equity)}</strong></div>
      <div>总收益<strong>{numberText(report.metrics.total_return, true)}</strong></div>
      <div>最大回撤<strong>{numberText(report.metrics.max_drawdown, true)}</strong></div>
      <div>Sharpe<strong data-testid="replay-sharpe">{numberText(report.metrics.sharpe)}</strong><small>{String(report.metrics.risk_status)}</small></div>
      <div>总费用<strong>{numberText(report.metrics.total_fees)}</strong></div>
      <div>最终现金 / 数量<strong>{numberText(report.final_cash)} / {numberText(report.final_position)}</strong></div>
    </div>}
    {view === 'curve' && <div className="research-curve"><AxisSeriesChart series={series} xAxisLabel="估值序号（含初始权益）" yAxisLabel="CNY 权益" ariaLabel="版本回测资金权益曲线" emptyText="没有可用权益序列" /></div>}
    {view === 'rules' && <><h4>冻结成交配置</h4>
    <dl className="research-facts">
      {Object.entries(report.execution_config).map(([name, value]) => <div key={name}><dt>{configLabels[name] ?? name}</dt><dd>{String(value)}</dd></div>)}
    </dl>
    </>}
    {view === 'trades' && <><header><h4>逐笔成交账本 · {report.trades.length} 笔</h4><div><button disabled={page === 0} onClick={() => setPage(page - 1)}>上一页</button><span> {page + 1} / {Math.max(1, Math.ceil(report.trades.length / 50))} </span><button disabled={(page + 1) * 50 >= report.trades.length} onClick={() => setPage(page + 1)}>下一页</button></div></header>
    <div className="research-table"><table><thead><tr><th>序号 / 行情</th><th>方向 / 原因</th><th>数量 / 价格</th><th>金额 / 费用</th><th>数量变化</th><th>现金变化</th></tr></thead><tbody>
      {report.trades.slice(page * 50, (page + 1) * 50).map((trade) => <tr key={trade.sequence}><td>{trade.sequence}<small>{trade.execution_bar}</small><small>{trade.timing === 'OPEN' ? '开盘成交' : '日内触发（无精确时刻）'}</small></td><td>{trade.side}<small>{trade.reason}</small></td><td>{numberText(trade.quantity)} / {numberText(trade.price)}</td><td>{numberText(trade.notional)} / {numberText(trade.fees)}</td><td>{numberText(trade.quantity_before)} → {numberText(trade.quantity_after)}</td><td>{numberText(trade.cash_before)} → {numberText(trade.cash_after)}</td></tr>)}
    </tbody></table></div>
    <p>未成交或受约束记录 {report.rejected.length} 条；策略决策 {report.decisions.length} 条。下载报告可检查全部决策、账户观察、拒绝原因和逐笔记录。</p>
    {report.trades.length === 0 && <p>该回放区间没有成交。</p>}
    {report.rejected.length > 0 && <ul>{Object.entries(report.rejected.reduce<Record<string, number>>((counts, item) => ({ ...counts, [item.reason]: (counts[item.reason] ?? 0) + 1 }), {})).map(([reason, count]) => <li key={reason}>{reason}：{count} 次</li>)}</ul>}
    </>}
    {view === 'rules' && <details><summary>版本、映射和数据证明</summary><pre>{JSON.stringify({ resource: report.resource, data_proof: report.snapshot.provenance }, null, 2)}</pre></details>}
  </article>;
}
