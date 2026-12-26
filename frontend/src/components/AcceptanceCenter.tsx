import { ArrowLeft, CalendarDays, CheckCircle2, CircleDashed, CircleX, Clock3, Download, RefreshCw, ShieldCheck } from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import { flowNames, isPreview, status, useAcceptance, type Evidence, type FlowName, type Snapshot } from '../services/acceptance';
import './AcceptanceCenter.css';

const observers = { RUNNING: '观察进程在线', OFFLINE: '观察进程离线', FINISHED: '观察已结束', UNKNOWN: '进程未知', OVERDUE: '观察已超期' };
const progressLabels = { WAITING_CLOSE: '等待收盘', ADVANCING: '等待检查回执', OVERDUE: '进度超期', REVIEW: '等待复核', FINISHED: '已结束', UNKNOWN: '进度未知' };
const databases = { UNKNOWN: '未探测', EVIDENCE_ONLY: '未探测，仅有历史证据', REACHABLE: '最近探测可达', UNREACHABLE: '最近探测失败' };
const alerts = {
  MISSED_WINDOW: '错过收盘窗口，请复核交易日缺口', OBSERVER_OFFLINE: '观察进程离线，请核查运行状态',
  CHECK_OVERDUE: '收盘检查超期，请复核最新记录', DATE_EVIDENCE_INVALID: '交易日证据无效，请复核日期',
  REVIEW_REQUIRED: '需要人工复核验收记录',
};
const calendarStates = { OK: '覆盖充足', RENEW_SOON: '即将续期', INSUFFICIENT: '覆盖不足', EXPIRED: '已过期', UNKNOWN: '未确认' };
const stages: Record<string, string> = {
  OBSERVING: '观察中', COMPLETED: '已完成', WAITING: '等待中', RUNNING: '运行中', QUEUED: '排队中',
  CANCELLED: '已取消', PAUSED: '已暂停', BUDGET_EXHAUSTED: '预算已用尽', FAILED: '失败', APPROVED: '已批准',
};
const labels: Record<string, string> = {
  a_finance: '财务重放', a_model_proposals: '因子提案', a_authority: '策略授权', a_actual_dates: '实际交易日',
  a_session_projection: '时序投影', a_runtime_feedback: '运行反馈', a_loop_outcome: '迭代结果',
  a_successor_model_proposals: '后续模型提案', a_binding: '模拟绑定', a_run: '运行记录',
  pa_finance: '财务重放', pa_feedback: '收盘反馈', pa_model_stages: '模型双阶段', pa_actual_roundtrip: '开平仓闭环',
};
const reasons: Record<string, string> = {
  EVIDENCE_MISSING: '未找到对应的验收记录', EVIDENCE_INVALID: '证据格式无效，等待复核',
  EVIDENCE_INCOMPLETE: '验收证据不完整', EVIDENCE_MISMATCH: '证据与运行记录不一致',
  CHECK_FAILED: '检查失败，请复核观察进程和记录', OPERATOR_STOP: '操作员已停止观察',
  PAPER_ACTUAL_TRADING_DATES_PENDING: '等待实际交易日收盘，补齐模拟观察记录',
  WAITING_PROTECTIVE_EXIT: '已建仓，等待保护条件触发平仓', WAITING_ENTRY_CLOSE: '等待开仓交易日收盘',
  PLAN_ENDED_UNFILLED: '计划已结束，未成交', REVIEWED_WINDOW_ENDED: '已审核的观察窗口结束',
  REVIEW_TERMINAL_GATES: '运行已结束，需复核最终验收条件', PA_MISSED_CLOSE_NO_BACKFILL: '错过收盘，保留缺口',
  INSPECT_POST_CLOSE_GATES: '等待收盘后核验', A_LOOP_VERIFIED: '量化研究闭环已核验',
  PA_NATURAL_ROUNDTRIP_VERIFIED: '已核验自然开仓与保护性平仓', RUN_ENDED: '本轮运行已结束',
  REVIEWED_CALENDAR_NEXT_OPEN_REQUIRED: '等待下一已审核交易日', MISSED_PREOPEN_TARGET_WINDOW: '已错过盘前窗口',
  PAPER_SESSION_NOT_ELIGIBLE: '当前场次不符合模拟条件', REVIEW_REQUIRED: '需要复核记录', END_OF_CAPTURE_WINDOW: '采集窗口已结束',
  A_FINANCIAL_REPLAY_MATCHED: '模拟账务重算一致', PA_FINANCIAL_REPLAY_MATCHED: '模拟账务重算一致',
  A_REAL_MODEL_PROPOSALS_VERIFIED: '真实模型提案已核验', A_REAL_MODEL_PROPOSAL_EVIDENCE_REQUIRED: '缺少真实模型提案证据',
  A_CURRENT_AUTHORITY_VALID: '当前策略授权有效', A_CURRENT_BINDING_PAUSED: '当前策略绑定已暂停',
  A_ACTUAL_RUNTIME_DATES_VERIFIED: '已核验实际运行日期', A_SESSION_CH_VERIFIED: '场次投影已核验',
  A_THREE_SESSION_PROJECTIONS_REQUIRED: '等待三个交易日的时序投影', A_VERIFIED_RUNTIME_WINDOW_REQUIRED: '等待完整观察窗口核验',
  A_SCOPED_FEEDBACK_VERIFIED: '本轮反馈已核验', A_RUNTIME_FEEDBACK_PROJECTION_REQUIRED: '等待运行反馈写入时序库',
  A_NO_SUPPORTED_CHANGE_STOPPED: '证据不足以支持调整，已停止迭代', A_FEEDBACK_FINALIZATION_REQUIRED: '等待确认最终反馈',
  A_ACTIVE_SUCCESSOR_AUTHORITY_VERIFIED: '后续策略授权已核验', A_AUTHORIZED_SUCCESSOR_REQUIRED: '等待后续策略授权',
  A_SUCCESSOR_VALIDATION_AND_EXPLICIT_HANDOFF_REQUIRED: '等待后续策略验证与交接', A_SUCCESSOR_VALIDATED_AND_SELECTED: '后续策略已验证并选定',
  PA_CURRENT_CH_FEEDBACK_VERIFIED: '本轮反馈投影已核验', PA_CURRENT_RECONCILIATION_REQUIRED: '等待本轮收盘对账',
  PA_TWO_REAL_MODEL_STAGES_VERIFIED: '真实模型诊断与决策已核验', PA_REAL_MODEL_STAGE_EVIDENCE_REQUIRED: '缺少诊断或决策的模型证据',
  PA_NATURAL_ROUNDTRIP_EVIDENCE_REQUIRED: '等待完整的自然开平仓记录', PA_PUBLISHED_RECONCILIATION_REQUIRED: '等待发布对账结果',
  QUALIFIED_PAPER_BINDING_REQUIRED: '等待合格的模拟策略绑定', A_RUN_NOT_FOUND: '未找到运行记录',
};
const bj = new Intl.DateTimeFormat('zh-CN', { timeZone: 'Asia/Shanghai', year: 'numeric', month: '2-digit', day: '2-digit',
  hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23' });
function dateTime(date?: string | null) {
  return date && Number.isFinite(Date.parse(date)) ? bj.format(new Date(date)) : '—';
}

// Keep only validated fields used by the view, even if the server later adds private data.
function iso(value: string | null) {
  return typeof value === 'string' && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?(?:Z|[+-]\d\d:\d\d)$/.test(value)
    && Number.isFinite(Date.parse(value)) ? value : null;
}
function summary(f: Evidence): Evidence {
  const known = <T extends string>(value: T | null | undefined, dict: object): value is T =>
    typeof value === 'string' && Object.hasOwn(dict, value);
  const count = (n: number | null) => n != null && Number.isSafeInteger(n) && n >= 0 ? n : null;
  const amount = (v: string | null) => typeof v === 'string' && /^\d{1,14}(?:\.\d{1,12})?$/.test(v) ? v : null;
  const timeline = (Array.isArray(f.timeline) ? f.timeline : []).flatMap(t =>
    typeof t?.date === 'string' && /^\d{4}-\d\d-\d\d$/.test(t.date) && Number.isFinite(Date.parse(t.date))
    && new Date(t.date).toISOString().slice(0, 10) === t.date && (t.state === 'CLOSED' || t.state === 'PENDING')
      ? [{ date: t.date, state: t.state }] : []);
  return {
    flow: f.flow, run_id: typeof f.run_id === 'string' && /^[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}$/i.test(f.run_id) ? f.run_id : null,
    state: known(f.state, status) ? f.state : 'UNAVAILABLE', observer: known(f.observer, observers) ? f.observer : 'UNKNOWN',
    progress: known(f.progress, progressLabels) ? f.progress : 'UNKNOWN', database: known(f.database, databases) ? f.database : 'UNKNOWN',
    alert: known(f.alert, alerts) ? f.alert : null, timeline, reason: known(f.reason, reasons) ? f.reason : 'REVIEW_REQUIRED',
    workflow_state: known(f.workflow_state, stages) ? f.workflow_state : null,
    checked_at: iso(f.checked_at), next_close: iso(f.next_close), stop_before: iso(f.stop_before),
    observed: count(f.observed), required: count(f.required), orders: count(f.orders), fills: count(f.fills),
    pending: count(f.pending), protections: count(f.protections), quantity: amount(f.quantity), reconciliations: count(f.reconciliations),
    calls: count(f.calls), fee_upper_cny: amount(f.fee_upper_cny), new_model_calls: count(f.new_model_calls),
    gates: f.gates.flatMap(g => known(g?.name, labels) && (g.state === 'PASS' || g.state === 'FAIL' || g.state === 'WAIT')
      ? [{ name: g.name, state: g.state, reason: known(g.reason, reasons) ? g.reason : 'REVIEW_REQUIRED' }] : []),
  };
}

function download(snapshot: Snapshot) {
  const data = { read_only: true, checked_at: iso(snapshot.checked_at), flows: snapshot.flows.map(summary) };
  const link = document.createElement('a');
  link.href = URL.createObjectURL(new Blob([JSON.stringify(data, null, 2)], { type: 'application/json' }));
  link.download = 'xuntrade-acceptance.json';
  link.click();
  window.setTimeout(() => URL.revokeObjectURL(link.href), 1000);
}

function Calendar({ value }: { value: Snapshot['calendar'] }) {
  return <section className="ac-calendar">
    <strong><CalendarDays size={17} />随附交易日历</strong>
    <span className="ac-tag" data-tone={value.state}>{calendarStates[value.state]}</span>
    <span>剩余 <b>{value.remaining ?? '—'}</b> 个交易日 · 需 {value.required ?? '—'} 个</span>
    <span>验证期末 {dateTime(value.holdout_end)}</span><span>失效时间 {dateTime(value.expires)}</span>
    <small title={value.version ?? undefined}>仅供新研究参考 · {value.version?.split(':')[0] ?? '版本未知'}</small>
  </section>;
}

function comparison(f: Evidence): Record<string, string | number | null> {
  return {
    验收: status[f.state], 进程: observers[f.observer], 进度: progressLabels[f.progress ?? 'UNKNOWN'],
    数据库: databases[f.database ?? 'UNKNOWN'], 告警: f.alert ? alerts[f.alert] : '未报告', 原因: reasons[f.reason],
    收盘次数: f.observed, 下次收盘: dateTime(f.next_close), 截止: dateTime(f.stop_before),
    订单: f.orders, 成交: f.fills, 待处理: f.pending, 保护单: f.protections, 持仓: f.quantity,
    对账: f.reconciliations, 模型调用: f.calls, 观察期新增: f.new_model_calls, 费用上限: f.fee_upper_cny,
    ...Object.fromEntries(f.gates.map(g => [labels[g.name], status[g.state]])),
    ...Object.fromEntries((f.timeline ?? []).map(t => [t.date, t.state === 'CLOSED' ? '已收盘' : '待收盘'])),
  };
}

function Timeline({ item, previous }: { item: Evidence; previous: Evidence[] }) {
  const [selection, select] = useState<Evidence>();
  const prior = selection && previous.includes(selection) ? selection : previous[0];
  const before = prior ? comparison(prior) : {};
  const now = comparison(item);
  const changed = [...new Set([...Object.keys(before), ...Object.keys(now)])].filter(k => before[k] !== now[k]);
  return <details className="ac-timeline">
    <summary>收盘时间线与历史对比 <span>本次浏览 · {previous.length + 1} 条</span></summary>
    <div className="ac-days">
      {item.timeline?.length ? item.timeline.map(t => <span key={t.date} data-tone={t.state === 'CLOSED' ? 'PASS' : 'WAIT'}>
        <time dateTime={t.date}>{t.date}</time> {t.state === 'CLOSED' ? '已收盘' : '待收盘'}
      </span>) : '暂无交易日证据'}
    </div>
    <label className="ac-compare">对比记录
      <select disabled={!prior} value={previous.indexOf(prior)} onChange={event => select(previous[Number(event.target.value)])}>
        {!prior && <option value={-1}>暂无同一运行的历史记录</option>}
        {previous.map((p, index) => <option key={index} value={index}>
          {index === 0 ? '上次' : '前 ' + (index + 1) + ' 次'} · {dateTime(p.checked_at)} · {status[p.state]}
        </option>)}
      </select>
    </label>
    {prior && <div className="ac-diff" aria-live="polite">
      {changed.length ? changed.map(k => <div key={k}><b>{k}</b> {before[k] ?? '—'} → {now[k] ?? '—'}</div>)
        : '核验结果无变化'}
    </div>}
    <small>只保留本页刷新时的最近 50 条不同记录，重载页面后清空。</small>
  </details>;
}

function Flow({ name, item, previous }: { name: FlowName; item?: Evidence; previous: Evidence[] }) {
  const gates = item?.gates ?? [];
  const passed = gates.filter(g => g.state === 'PASS').length;
  const observe = item?.observer ?? 'UNKNOWN';
  const state = item?.state ?? 'UNAVAILABLE';
  const numbers = [
    ['模拟订单', item?.orders], ['成交', item?.fills], ['待处理', item?.pending],
    ['保护单', item?.protections], ['持仓数量', item?.quantity], ['对账次数', item?.reconciliations],
    ['模型调用', item?.calls], ['观察期新增', item?.new_model_calls],
    ['费用上限', item?.fee_upper_cny ? '¥' + item.fee_upper_cny : null],
  ];
  return <article className="ac-flow" data-name={name}>
    <header>
      <span className="ac-mark">{name}</span>
      <div><h2>{name === 'A' ? '量化研究' : 'B · Agent 分析'}</h2>
        <small title={item?.run_id ?? undefined}>{item?.run_id ? '运行 ' + item.run_id.slice(0, 8) : '暂无运行编号'}
          {item?.workflow_state && ' · ' + (stages[item.workflow_state] ?? '状态未知')}</small>
      </div>
      <span data-tone={observe} className="ac-observer">{observers[observe]}</span>
      <span data-tone={state} className="ac-tag">{status[state]}</span>
    </header>
    <div className="ac-health">
      <span className="ac-progress" data-tone={item?.progress}>进度 · {progressLabels[item?.progress ?? 'UNKNOWN']}</span>
      <span className="ac-database" data-tone={item?.database}>数据库 · {databases[item?.database ?? 'UNKNOWN']}</span>
    </div>
    {item?.alert && <p className="ac-alert" role="alert">{alerts[item.alert]}</p>}
    <div className="ac-highlight">
      <strong title={item?.reason}>{reasons[item?.reason ?? 'EVIDENCE_MISSING'] ?? '需要复核验收依据'}</strong>
      <span>已观察收盘 <b>{item?.observed ?? '—'}{item?.required != null && ' / ' + item.required}</b> 次</span>
    </div>
    <dl className="ac-times">
      <div><dt>记录更新</dt><dd>{dateTime(item?.checked_at)}</dd></div>
      <div><dt>下次收盘</dt><dd>{dateTime(item?.next_close)}</dd></div>
      <div><dt>观察截止</dt><dd>{dateTime(item?.stop_before)}</dd></div>
    </dl>
    {item && <Timeline item={item} previous={previous} />}
    <section className="ac-gates">
      <h3>验收证据 {gates.length ? <><progress value={passed} max={gates.length} aria-label="已通过的核验项" />
        <span>{passed} / {gates.length} 项通过</span></> : <span>暂缺记录</span>}</h3>
      {gates.map(g => {
        const Icon = g.state === 'PASS' ? CheckCircle2 : g.state === 'FAIL' ? CircleX : Clock3;
        return <div key={g.name} title={g.reason} data-tone={g.state}>
          <Icon size={15} /><b>{labels[g.name] ?? g.name}</b>
          <span>{reasons[g.reason] ?? '需要复核验收依据'}</span><em>{g.state === 'WAIT' ? '等待中' : status[g.state]}</em>
        </div>;
      })}
      {!gates.length && <p><CircleDashed size={19} />未收到可核验的条目</p>}
    </section>
    <h3>模拟订单与对账</h3>
    <dl className="ac-ledger">{numbers.map(([title, value]) =>
      <div key={title}><dt>{title}</dt><dd>{value ?? '—'}</dd></div>)}</dl>
  </article>;
}

function EvidenceColumns({ snapshot }: { snapshot: Snapshot }) {
  // Only evidence from a flow counts. The HTTP snapshot time changes on every read.
  const current = useMemo(() => snapshot.flows.map(summary), [snapshot]);
  const [history, setHistory] = useState<Evidence[][]>([]);
  useEffect(() => {
    const fingerprint = JSON.stringify(current);
    setHistory(old => [current, ...old.filter(previous => JSON.stringify(previous) !== fingerprint)].slice(0, 50));
  }, [current]);
  return <div className="ac-columns">{flowNames.map(name => {
    const item = current.find(f => f.flow === name);
    const seen = new Set([JSON.stringify(item)]);
    const previous = history.flat().filter(f => {
      if (!item?.run_id || f.flow !== name || f.run_id !== item.run_id) return false;
      const key = JSON.stringify(f);
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    }).slice(0, 49);
    return <Flow key={name + item?.run_id} name={name} item={item} previous={previous} />;
  })}</div>;
}

export default function AcceptanceCenter() {
  const { snapshot, busy, error, refresh } = useAcceptance();
  return <main className="ac-center" aria-busy={busy}>
    <header className="ac-top">
      <div><div className="ac-context">{!isPreview && <Link to="/workspace"><ArrowLeft size={14} />总览</Link>}
        <ShieldCheck size={15} />隔离验收 · 合成行情 · 只读</div><h1>双工作流运行与验收中心</h1></div>
      <span role="status">查询时间 · 北京时间 {snapshot ? dateTime(snapshot.checked_at) : busy ? '正在核验…' : '—'}</span>
      {snapshot && <button type="button" disabled={busy} className="ac-export" onClick={() => download(snapshot)}>
        <Download size={15} />导出脱敏 JSON</button>}
      <button type="button" disabled={busy} onClick={refresh}><RefreshCw size={15} />{busy ? '读取中' : '刷新'}</button>
    </header>
    {error && <p className="ac-error" role="alert">{error}</p>}
    {snapshot && <>
      <Calendar value={snapshot.calendar} />
      <EvidenceColumns snapshot={snapshot} />
      <footer>所有时间均为北京时间 · “—” 表示暂无数据或不适用 · 费用上限仅作估算，实际扣费以服务商账单为准</footer>
    </>}
  </main>;
}
