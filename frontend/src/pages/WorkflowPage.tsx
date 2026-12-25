import { useEffect, useRef, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { useTaskPolling } from '../hooks/useTaskPolling';
import { controlWorkflow, createWorkflow, getWorkflow, getWorkflowCapabilities, listWorkflows, workflowStages, validWorkflowId, workflowReviewUrl } from '../services/workflowApi';
import './WorkflowPage.css';

const labels: Record<string, string> = { DATA_CHECK: '数据中台与行情检查', RESEARCH_DESIGN: '选定标的与研究设计', FACTOR_SEARCH: 'LLM 单因子挖掘', COMBINATION: '多因子合成', ASSEMBLY_BACKTEST: '策略装配与回测', ATTRIBUTION: '回测归因与优化', INDEPENDENT_VALIDATION: '独立样本验证', PAPER_ADMISSION: 'Paper 策略准入', PAPER_RUNNING: 'Paper 运行观察', RECONCILIATION: '收盘对账与迭代',
  QUEUED: '排队中', RUNNING: '运行中', WAITING: '等待依赖', OBSERVING: '观察中', PAUSED: '已暂停', CANCELLED: '已取消', COMPLETED: '已完成', NO_QUALIFIED_CANDIDATE: '无合格候选', BUDGET_EXHAUSTED: '资源额度已用完', FAILED: '失败', SUCCEEDED: '已完成', ACTIVE: '运行中', READY: '已就绪', COLLECTING: '采集中', WAITING_CH: '等待 ClickHouse', WAITING_WINDOW: '等待行情闭合', WAITING_METADATA: '等待审核元数据', REQUESTED: '已登记',
  ENTRY: '开仓', EXIT: '平仓', TAKE_PROFIT: '止盈', STOP_LOSS: '止损', ROLE_FACTORS: '四角色因子评价', BUNDLE_BACKTESTS: '组合回测', INDEPENDENT_BUNDLE: '独立验证', PAPER_RUNTIME: '运行对账', RUNTIME_CONTRAST: '运行归因对照',
  PAPER_ACTUAL_TRADING_DATES_PENDING: '等待实际交易日期收盘；历史种子不计入运行天数', MODEL_BUDGET_REQUIRED: '等待操作员关联模型预算，页面不会自动授予新额度', MODEL_PROPOSAL_PENDING: '等待模型候选', DATA_RANGE_DELIVERY_REQUIRED: '等待数据中台交付完整行情范围', FUTURE_REVIEWED_CALENDAR_REQUIRED: '等待覆盖未来窗口的审核交易日历', FUTURE_RANGE_PENDING: '等待已声明的未来行情范围',
};
const label = (value: string) => labels[value] ?? value;
const never = () => false;
const money = (value: unknown) => value == null ? '—' : Number(value).toLocaleString('zh-CN', { maximumFractionDigits: 8 });
const record = (value: unknown): Record<string, unknown> => value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : {};
const rows = (value: unknown): Record<string, unknown>[] => Array.isArray(value) ? value.map(record) : [];
const terminal = new Set(['COMPLETED','CANCELLED','NO_QUALIFIED_CANDIDATE','BUDGET_EXHAUSTED','FAILED']);

export default function WorkflowPage() {
  const [params, setParams] = useSearchParams();
  const selected = params.get('run');
  const caps = useTaskPolling('capabilities', getWorkflowCapabilities, () => true);
  const recent = useTaskPolling(caps.value?.enabled ? 'recent' : null, listWorkflows, never, 5000);
  const detail = useTaskPolling(caps.value?.enabled ? selected : null, getWorkflow, never, 5000);
  const controls = useRef<HTMLElement>(null);
  const evidencePane = useRef<HTMLDivElement>(null);
  const [instrument, setInstrument] = useState('600519');
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState('');
  const command = useRef<AbortController | null>(null);
  useEffect(() => () => command.current?.abort(), []);
  useEffect(() => { command.current?.abort(); setBusy(false); setNotice(''); }, [selected]);
  const current = detail.value;
  const evidence = current?.evidence;
  // Preserve the current report when scrolling transfers between the evidence
  // pane and the document. The selected run and its open details stay mounted.
  useEffect(() => {
    const pane = evidencePane.current;
    if (!pane) return;
    const desktop = matchMedia('(min-width: 1181px), (min-width: 1101px) and (orientation: portrait)');
    let local = desktop.matches;
    let anchor: { section: Element; fraction: number } | undefined;
    const remember = () => {
      if (desktop.matches !== local) return;
      const edge = local ? pane.getBoundingClientRect().top : 0;
      anchor = undefined;
      if (local ? pane.scrollTop === 0 : pane.getBoundingClientRect().top > 0) return;
      for (const section of Array.from(pane.children)) {
        const box = section.getBoundingClientRect();
        if (box.bottom > edge) {
          anchor = { section, fraction: (edge - box.top) / box.height };
          break;
        }
      }
    };
    const transfer = () => {
      local = desktop.matches;
      if (!anchor?.section.isConnected) return;
      const box = anchor.section.getBoundingClientRect();
      const top = box.top + box.height * anchor.fraction;
      if (local) pane.scrollTop += top - pane.getBoundingClientRect().top;
      else window.scrollBy(0, top);
    };
    pane.addEventListener('scroll', remember);
    window.addEventListener('scroll', remember);
    desktop.addEventListener('change', transfer);
    return () => {
      pane.removeEventListener('scroll', remember);
      window.removeEventListener('scroll', remember);
      desktop.removeEventListener('change', transfer);
    };
  }, [current?.run.run_id]);
  const budget = evidence?.budget;
  const run = current?.run;
  const refresh = () => { recent.refresh(); detail.refresh(); };
  const execute = async (action: string) => {
    if (busy || !selected) return;
    if ((action === 'cancel' || action.startsWith('paper-version/')) && !window.confirm(action === 'cancel' ? '取消本次研究活动？已接纳的独立 Paper 账户需要另行暂停。' : '执行显式 Paper 版本交接？服务端将重新检查两个账户、平仓状态和当前资格。')) return;
    const controller = new AbortController(); command.current = controller; setBusy(true); setNotice('');
    try {
      await controlWorkflow(selected, action, controller.signal);
      if (!controller.signal.aborted) { setNotice('操作已接纳，正在刷新服务端状态。'); refresh(); }
    } catch (error) { if (!controller.signal.aborted) setNotice(error instanceof Error ? error.message : '操作失败'); }
    finally { if (!controller.signal.aborted) setBusy(false); }
  };
  const create = async () => {
    if (busy) return;
    const controller = new AbortController(); command.current = controller; setBusy(true); setNotice('');
    try {
      const value = await createWorkflow(instrument, controller.signal);
      if (!controller.signal.aborted) { setParams({ run: value.run.run_id }); recent.refresh(); }
    } catch (error) { if (!controller.signal.aborted) setNotice(error instanceof Error ? error.message : '创建失败'); }
    finally { if (!controller.signal.aborted) setBusy(false); }
  };
  const factorReports = evidence?.reports.filter((item) => rows(item.summary.candidates).length > 0) ?? [];
  const trials: Array<Record<string, unknown> & { generation: number }> = evidence?.reports.filter((report) => report.kind === 'BUNDLE_BACKTEST').flatMap((report) => rows(report.summary.trials).map((trial) => ({ ...trial, generation: report.generation }))) ?? [];
  const parent = evidence?.successors.find((edge) => edge.child_run_id === selected);
  const child = evidence?.successors.find((edge) => edge.parent_run_id === selected);

  return <section className="page page--scroll wf-page">
    <header className="wf-header"><div><p className="wf-eyebrow">工作流 A · QUANT STRATEGY</p><h1>量化研究工作流</h1><p>数据中台 → 因子 → 组合 → 回测 → Paper → 结果迭代</p></div><button onClick={refresh}>刷新</button></header>
    {import.meta.env.VITE_PAPER_SYNTHETIC_DATA !== '1' && <p className="wf-banner">模拟数据 · 自有合成行情 · 仅用于技术与稳定性验证，结果不代表真实市场表现。</p>}
    {(caps.error || recent.error || detail.error) && <p role="alert" className="wf-error">{caps.error || recent.error || detail.error}</p>}
    {caps.value?.enabled === false && <p role="status">当前部署未启用量化工作流，请使用已启用该能力的独立环境。</p>}
    {caps.value?.enabled && <>
      <div className="wf-toolbar"><label>活动<select aria-label="研究活动" value={selected ?? ''} disabled={busy} onChange={(event) => setParams(event.target.value ? { run: event.target.value } : {})}>
        <option value="">选择最近活动</option>{selected && !recent.value?.items.some((item) => item.run_id === selected) && <option value={selected}>{selected}</option>}
        {recent.value?.items.map((item) => <option key={item.run_id} value={item.run_id}>{item.request.instrument_id.split(':').at(-1)} · {label(item.state)} · {item.run_id.slice(-8)}</option>)}
      </select></label><details className="wf-create"><summary>新建模拟研究</summary><div><label>标的<select aria-label="模拟研究标的" value={instrument} disabled={busy} onChange={(event) => setInstrument(event.target.value)}><option>600519</option><option>600036</option></select></label><p>使用已声明的 300 根合成日线，由 D0 交付。模型请求须先由操作员关联既有预算。</p><button data-tone="start" disabled={busy} onClick={() => void create()}>创建研究活动</button></div></details></div>
      {!selected && <p className="wf-empty">选择一项活动查看证据，或新建一项模拟研究。页面不填充演示结果。</p>}
      {selected && !current && !detail.error && <p role="status">正在读取工作流…</p>}
      {current && run && evidence && <>
        <section className="wf-status" aria-label="当前研究活动" ref={controls} tabIndex={-1}><div><h2>{run.request.instrument_id.split(':').at(-1)} <span className="wf-badge">{label(run.state)}</span></h2><p>{label(run.stage)} · 第 {run.generation + 1} 轮</p><p data-testid="workflow-reason">{run.reason ? label(run.reason) : '等待服务端推进'}</p><small>活动 {run.run_id} · 最近更新 {new Date(run.updated_at).toLocaleString('zh-CN')}</small></div>
          <div className="wf-actions">
            {selected === run.run_id && validWorkflowId(run.run_id) &&
              <Link className="wf-review-link" to={workflowReviewUrl('A', run.run_id)}>问答复盘 · A</Link>}
            <button data-tone="stop" disabled={busy || terminal.has(run.state) || run.state === 'PAUSED'} onClick={() => void execute('pause')}>暂停研究</button><button data-tone="start" disabled={busy || !['PAUSED','WAITING','OBSERVING'].includes(run.state)} onClick={() => void execute('resume')}>恢复研究</button><button data-tone="stop" disabled={busy || terminal.has(run.state)} onClick={() => void execute('cancel')}>取消研究</button></div></section>
        <div className="wf-grid"><section className="wf-panel wf-flow" aria-label="执行顺序" tabIndex={0}><h2>执行顺序</h2><ol>{workflowStages.map((stage, index) => {
          const step = [...current.steps].reverse().find((item) => item.stage === stage && item.generation === run.generation);
          return <li key={stage} className={stage === run.stage ? 'is-current' : ''} aria-current={stage === run.stage ? 'step' : undefined}><span className="wf-number">{String(index + 1).padStart(2, '0')}</span><div><strong>{label(stage)}</strong><small>{step ? label(step.state) : '尚未进入'}{stage === 'DATA_CHECK' && evidence.range_delivery ? ` · D0 ${label(evidence.range_delivery.state)} · CH ${evidence.range_delivery.projection_state ?? '待投影'}` : ''}</small></div></li>;
        })}</ol><p className="wf-muted">回测归因可返回第 3 / 4 步；实际收盘归因创建后继版本，重新验证后显式交接。</p></section>
        <div className="wf-content" ref={evidencePane} role="region" aria-label="研究结果与证据" tabIndex={0}><section className="wf-panel"><h2>模型预算与资源</h2>{budget ? <><dl className="wf-facts"><div><dt>本轮共享上限</dt><dd>¥{money(budget.authorized_cny)}</dd></div><div><dt>累计费用上界</dt><dd>¥{money(budget.committed_cny)}</dd></div><div><dt>在途预留</dt><dd>¥{money(budget.reserved_cny)}</dd></div><div><dt>模型请求</dt><dd>{budget.model_calls} / {budget.max_model_requests}</dd></div><div><dt>活动数</dt><dd>{budget.activities} / {budget.max_runs}</dd></div><div><dt>累计回测</dt><dd>{budget.backtests} / {budget.max_backtests}</dd></div></dl><p className="wf-muted">费用按价格上界估算，非供应商账单；未知调用保留预留。后继活动共享额度。原 A 活动上限 {budget.base_max_runs ?? budget.max_runs}；已审核追加 PA 活动 {budget.pa_additional_activities ?? 0}。</p></> : <p>尚未关联模型预算。请由操作员使用既有授权完成关联。</p>}</section>
        <section className="wf-panel"><h2>研究结果</h2>{evidence.reports.length === 0 && <p>尚无已接纳研究报告。</p>}
          {factorReports.map((report) => <details key={report.result_id}><summary>第 {report.generation + 1} 轮 · {rows(report.summary.candidates).length} 个因子候选 · CH {label(report.projection_state)}</summary><div className="wf-table" role="region" aria-label="因子候选表" tabIndex={0}><table><thead><tr><th>角色</th><th>公式</th><th>选择段净收益</th></tr></thead><tbody>{rows(report.summary.candidates).map((candidate, i) => <tr key={i}><td>{label(String(candidate.role))}</td><td><code>{String(candidate.formula)}</code></td><td>{money(record(record(record(candidate.role_reports).selection).metrics).net_profit)}</td></tr>)}</tbody></table></div></details>)}
          {trials.length > 0 && <details><summary>{trials.length} 个组合回测结果</summary><div className="wf-table" role="region" aria-label="组合回测结果表" tabIndex={0}><table><thead><tr><th>轮次 / 包</th><th>训练净收益</th><th>选择净收益</th><th>选择段资格</th></tr></thead><tbody>{trials.map((trial, i) => <tr key={i}><td>{Number(trial.generation) + 1} / {String(trial.bundle_hash).slice(0, 10)}</td><td>{money(record(record(record(trial.train).header).metrics).net_profit)}</td><td>{money(record(record(record(trial.selection).header).metrics).net_profit)}</td><td>{record(record(trial.selection).qualification).passed ? '通过' : '未通过'}</td></tr>)}</tbody></table></div></details>}
          <p>独立资格：{current.bundle_qualification ? (current.bundle_qualification.passed ? `技术验证通过，有效至 ${new Date(current.bundle_qualification.valid_to).toLocaleString('zh-CN')}` : '未通过') : '尚未形成'}。</p>
          {evidence.future_input && <p>后继未来样本：{evidence.future_input.snapshot_id ? '已冻结独立输入' : '已声明，等待新范围交付'}。</p>}
          <details><summary>组合、研究设计与报告证据</summary><pre>{JSON.stringify({ study: current.study_design, combination: current.combination_set, reports: evidence.reports }, null, 2)}</pre></details>
        </section>
        <section className="wf-panel"><h2>Paper 与结果迭代</h2>{evidence.paper ? <><dl className="wf-facts"><div><dt>独立运行控制</dt><dd>{label(evidence.paper.state)}</dd></div><div><dt>账面可用现金</dt><dd>¥{money(evidence.paper.available_cash)}</dd></div><div><dt>预留现金</dt><dd>¥{money(evidence.paper.reserved_cash)}</dd></div><div><dt>委托 / 成交</dt><dd>{evidence.paper.orders} / {evidence.paper.fills}</dd></div><div><dt>已记录收盘</dt><dd>{evidence.paper.recorded_sessions}</dd></div></dl><p className="wf-muted">以上是 PG 当前账面观测，未发起新的金融对账；收盘记录数量不等于实际日期验收。实际日期与资金一致性由运行归因处理器验证。</p><div className="wf-actions"><button data-tone="stop" disabled={busy || evidence.paper.state !== 'ACTIVE'} onClick={() => void execute('paper/pause')}>暂停 Paper</button><button data-tone="start" disabled={busy || evidence.paper.state !== 'PAUSED'} onClick={() => void execute('paper/resume')}>恢复 Paper</button><Link to="/paper">查看 Paper 审计</Link></div></> : <p>策略尚未进入 Paper。需要独立验证和当前用途准入。</p>}
          {(parent || child) && <p>{parent && <Link to={`/workflows?run=${parent.parent_run_id}`}>父版本</Link>} {child && <Link to={`/workflows?run=${child.child_run_id}`}>后继研究</Link>}</p>}
          {evidence.version && <p>家族当前版本：{evidence.version.active_run_id} · 修订 {evidence.version.revision}</p>}
          {evidence.paper && (parent || child) && <details><summary>显式版本交接</summary><p>仅允许直接父子版本；两个账户均须平仓、无在途委托、账务一致且目标资格有效。各账户保留原有资金。</p><div className="wf-actions">{parent && <button disabled={busy} onClick={() => void execute('paper-version/promote')}>切入当前后继版本</button>}{child && <button disabled={busy} onClick={() => void execute('paper-version/rollback')}>回退到当前父版本</button>}</div></details>}
        </section>
        <details className="wf-panel"><summary>数据交付与模型调用凭据摘要</summary><pre>{JSON.stringify({ data: current.data_requirement, range: evidence.range_delivery, model: evidence.model_calls, observed_at: evidence.observed_at }, null, 2)}</pre></details>
        <button type="button" className="wf-return" onClick={() => controls.current?.focus()}>返回研究控制区</button>
        </div></div>
      </>}
    </>}
    {notice && <p role="status" className="wf-notice">{notice}</p>}
  </section>;
}
