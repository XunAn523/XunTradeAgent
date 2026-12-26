import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { validWorkflowId, workflowReviewUrl } from '../services/workflowApi';
import { useSerialPolling } from '../hooks/useSerialPolling';
import { paCapabilities, paAccounts, paList, paDetail, paAccount, paStart, paApprove, paEdit, paControl, paCancelOrder,
  type PAAccount, type PAPolicy, type PAItem, type PADetail } from '../services/paWorkflowApi';
import './PAWorkflowPanel.css';
import PAManagementPanel from './PAManagementPanel';
const states: Record<string,string> = { QUEUED:'等待派发', WAITING_DATA:'等待数据中台', ANALYZING:'两阶段分析中', WAITING_APPROVAL:'待人工确认',
  APPROVED:'已批准，等待执行', EXECUTING:'Paper 委托处理中', OBSERVING:'已对账，持续观察', STOPPED:'已停止／无交易', PAUSED:'已暂停', CANCELLED:'已取消', FAILED:'需要复查' };
const actions: Record<string,string> = { ENTER_LONG:'做多开仓', REDUCE_LONG:'减仓', EXIT_LONG:'平仓', CANCEL_ORDER:'撤单', NO_TRADE:'不交易' };
const orderStates: Record<string,string> = { ACCEPTED:'待成交', PARTIALLY_FILLED:'部分成交', FILLED:'已全部成交', CANCELLED:'已撤销', EXPIRED:'已过期', EXPIRY_PENDING:'到期处理中，等待核对成交与余量', CANCEL_PENDING:'撤单待回执', EXECUTION_PENDING:'等待接纳', NO_TRADE:'不交易' };
const reasons: Record<string,string> = { PA_MODEL_BUDGET_REQUIRED:'等待关联原模型预算，尚未发起收费调用', PA_CONFIRMATION_REQUIRED:'请审阅最终版本后确认',
  PA_NO_TRADE:'建议不交易，保留分析证据', PA_D0_LATEST_CLOSED_SESSION_REQUIRED:'需要最新 D0 数据后重新分析', PA_ACCOUNT_CHANGED_REANALYZE:'账户发生变化，请重新分析',
  PA_RECONCILED_DESCRIPTIVE_FEEDBACK:'账本已核对，归因供复查', PA_ORDER_ACCEPTED:'委托已接纳，等待后续可成交日线', PA_EXECUTION_QUEUED:'最终计划已固定并派发' };
export default function PAWorkflowPanel({compact=false}:{compact?:boolean}) {
  const [enabled,setEnabled]=useState(false),[accounts,setAccounts]=useState<PAAccount[]>([]),[policies,setPolicies]=useState<PAPolicy[]>([]);
  const [items,setItems]=useState<PAItem[]>([]),[active,setActive]=useState(''),[detail,setDetail]=useState<PADetail|null>(null);
  const [instrument,setInstrument]=useState('EQUITY:CN.SSE:600519'),[account,setAccount]=useState(''),[quantity,setQuantity]=useState('100');
  const [objective,setObjective]=useState('根据最新闭合行情和账户状态，审阅开仓、持仓管理和保护条件。');
  const [mode,setMode]=useState('HUMAN_CONFIRMED'),[policy,setPolicy]=useState(''),[busy,setBusy]=useState(false),[error,setError]=useState(''),[notice,setNotice]=useState('');
  const [editQty,setEditQty]=useState(''),[editStop,setEditStop]=useState('');
  async function reload(signal?:AbortSignal) { const [a,r]=await Promise.all([paAccounts(signal),paList(signal)]); if(signal?.aborted)return;setAccounts(a.items);setPolicies(a.policies);setItems(r.items); }
  useEffect(()=>{const c=new AbortController();void paCapabilities(c.signal).then(async v=>{if(v.enabled&&!c.signal.aborted){setEnabled(true);await reload(c.signal);}}).catch(()=>{});return()=>c.abort();},[]);
  useEffect(()=>{if(!active&&items.length)setActive(items[0].request_id);},[active,items]);
  useEffect(()=>{setAccount(previous=>accounts.some(a=>a.account_id===previous&&a.instrument_id===instrument)?previous:accounts.find(a=>a.instrument_id===instrument&&a.state==='ACTIVE')?.account_id??'');},[instrument,accounts]);
  useEffect(()=>{if(policy&&!policies.some(p=>p.policy_id===policy&&p.account_id===account))setPolicy('');},[account,policies,policy]);
  useEffect(()=>{const c=new AbortController();setDetail(null);if(active)void paDetail(active,c.signal).then(v=>{if(!c.signal.aborted)setDetail(v);}).catch((e:Error)=>{if(!c.signal.aborted)setError(e.message);});return()=>c.abort();},[active]);
  useSerialPolling(enabled?`pa-panel:${active}`:null,async signal=>{const d=active?await paDetail(active,signal):null;if(signal.aborted)return;if(d)setDetail(d);await reload(signal);},()=>5000);
  async function command(work:()=>Promise<unknown>,message:string){if(busy)return;setBusy(true);setError('');setNotice('');try{await work();await reload();if(active)setDetail(await paDetail(active));setNotice(message);}catch(e){setError(e instanceof Error?e.message:'操作失败，可重试同一操作');}finally{setBusy(false);}}
  const current=detail?.plans.at(-1),plan=current?.body,state=detail?.run?.state??detail?.request.state,reason=detail?.run?.reason??detail?.request.reason;
  useEffect(()=>{setEditQty(plan?.quantity??'');setEditStop(plan?.stop_loss_price??'');},[current?.plan_hash]);
  const report=detail?.reconciliations.find(r=>r.projection_state==='READY');
  if(!enabled)return null;
  return <details className="pa-workflow-panel" open={!compact}
    onKeyDown={(event) => {
      if (event.key !== 'Escape' || !event.currentTarget.open) return;
      event.currentTarget.open = false;
      event.currentTarget.querySelector('summary')?.focus();
    }}
    onBlur={(event) => {
      if (compact && event.relatedTarget && !event.currentTarget.contains(event.relatedTarget)) {
        event.currentTarget.open = false;
      }
    }}>
    <summary>PA 执行工作流 <span>模拟数据 · 仅 Paper</span></summary>
    <div className="pa-workflow-body">
    <p>数据中台 → 账户感知诊断 → 决策计划 → 人工确认／已授权自动审批 → Paper → 对账归因</p>
    <div className="pa-controls">
      <label>标的<select aria-label="PA 合成标的" value={instrument} onChange={e=>setInstrument(e.target.value)}><option value="EQUITY:CN.SSE:600519">600519 · 合成行情</option><option value="EQUITY:CN.SSE:600036">600036 · 合成行情</option></select></label>
      <label>专属模拟账户<select aria-label="PA 专属账户" value={account} onChange={e=>setAccount(e.target.value)}><option value="">请选择或创建</option>{accounts.filter(a=>a.instrument_id===instrument).map(a=><option key={a.account_id} value={a.account_id}>{a.account_id.slice(-8)} · {a.state==='ACTIVE'?'可用':'暂停'} · ¥{Number(a.available_cash).toFixed(2)}</option>)}</select></label>
      <button type="button" disabled={busy} onClick={()=>void command(async()=>{const a=await paAccount(instrument);await reload();setAccount(a.account_id);},'已创建独立 Paper 账户')}>创建模拟账户</button>
      <label>计划数量<input aria-label="PA 计划数量" type="number" min="100" max="10000" step="100" value={quantity} onChange={e=>setQuantity(e.target.value)}/></label>
      <label>审批方式<select aria-label="PA 审批方式" value={mode} onChange={e=>{setMode(e.target.value);setPolicy('');}}><option value="HUMAN_CONFIRMED">人工确认</option><option value="AUTO">已授权自动审批</option></select></label>
      {mode==='AUTO'&&<label>已验收政策<select aria-label="PA 自动政策" value={policy} onChange={e=>setPolicy(e.target.value)}><option value="">请选择有效政策</option>{policies.filter(p=>p.account_id===account).map(p=><option key={p.policy_id} value={p.policy_id}>{p.policy_id.slice(-8)} · 已批准 {p.used}/{p.body.maximum_plans}</option>)}</select></label>}
    </div>
    <label className="pa-objective">分析目标<input aria-label="PA 分析目标" value={objective} maxLength={500} onChange={e=>setObjective(e.target.value)}/></label>
    <div className="pa-actions"><button data-tone="start" type="button" className="primary-button" disabled={busy||!account||objective.trim().length<3||!Number.isInteger(Number(quantity))||Number(quantity)<100||Number(quantity)>10000||Number(quantity)%100!==0||(mode==='AUTO'&&!policy)} onClick={()=>void command(async()=>{
      const r=await paStart({account_id:account,instrument_id:instrument,quantity:Number(quantity),objective,approval_mode:mode,policy_id:mode==='AUTO'?policy:null});setActive(r.request.request_id);
    },'已提交数据检查；收费分析需关联原预算')}>启动 PA 工作流</button><small>沿用原累计预算；未知费用不自动重试。自动审批需已验收政策。</small></div>
    {error&&<p role="alert" className="pa-error">{reasons[error]??error}</p>}{notice&&<p role="status">{notice}</p>}
    <PAManagementPanel runId={active} accountId={account} onChanged={()=>reload()}/>
    <div className="pa-controls"><label>最近活动<select aria-label="PA 活动" value={active} onChange={e=>setActive(e.target.value)}><option value="">尚无活动</option>{items.map(r=><option key={r.request_id} value={r.request_id}>{r.request.instrument_id.slice(-6)} · {states[r.state]??r.state} · {r.request_id.slice(-8)}</option>)}</select></label>{state&&<strong data-testid="pa-state">{states[state]??state}</strong>}{reason&&<span data-testid="pa-reason">{reasons[reason]??reason}</span>}</div>
    {detail?.run && detail.request.request_id === active && validWorkflowId(active) &&
      <Link className="pa-review-link" to={workflowReviewUrl('PA', active)}>问答复盘 · PA</Link>}
    {detail?.range_delivery&&<p>数据中台：{detail.range_delivery.state} · 投影 {detail.range_delivery.projection_state??'等待'}{detail.range_delivery.reason?` · ${detail.range_delivery.reason}`:''}</p>}
    {plan&&current&&detail&&<article className="pa-plan" aria-label="PA 最终计划"><strong>{actions[plan.action]??plan.action} · 版本 {current.revision} · {current.origin==='HUMAN_EDIT'?'人工修改':'PA 原始计划'}</strong>
      <p>数量 {plan.quantity} · 参考价 {plan.reference_price} · 止损 {plan.stop_loss_price??'—'} · 止盈 {plan.take_profit_price??'—'} · 有效至 {new Date(plan.valid_until).toLocaleString()}</p>
      <small>最终计划哈希 <code data-testid="pa-plan-hash">{current.plan_hash}</code></small>
      {state==='WAITING_APPROVAL'&&!detail.lifecycle?.plan_expired&&<div className="pa-controls"><label>缩小数量<input aria-label="PA 修改数量" type="number" step="100" value={editQty} onChange={e=>setEditQty(e.target.value)} disabled={plan.action!=='ENTER_LONG'}/></label><label>收紧止损<input aria-label="PA 修改止损" type="number" step="0.01" value={editStop} onChange={e=>setEditStop(e.target.value)} disabled={plan.action!=='ENTER_LONG'}/></label>
        <button type="button" disabled={busy||plan.action!=='ENTER_LONG'||(editQty===plan.quantity&&editStop===plan.stop_loss_price)} onClick={()=>void command(()=>paEdit(active,{...plan,quantity:editQty,stop_loss_price:editStop}),'已保存新版本，请重新审阅最终哈希')}>保存人工修改</button>
        <button type="button" className="primary-button" disabled={busy||editQty!==plan.quantity||editStop!==(plan.stop_loss_price??'')} onClick={()=>void command(()=>paApprove(active,current.plan_hash),'已确认最终计划，等待 Paper 接纳')}>确认此版本并提交 Paper</button></div>}
      {detail.approvals.map(a=><p key={a.approval_id}>批准方式：{a.mode==='AUTO'?'自动政策':'人工确认'}</p>)}
      {detail.lifecycle&&<p data-testid="pa-lifecycle">计划／委托状态：{orderStates[detail.lifecycle.state]??states[detail.lifecycle.state]??detail.lifecycle.state}</p>}
      {detail.lifecycle?.orders.some(o=>o.reason==='PA_CLOSE_FACT_TIMEOUT')&&
        <p role="status">收盘行情未在时限内确认，已撤销剩余委托。已成交部分继续保留原保护规则。</p>}
      {detail.lifecycle?.orders.map(o=><div key={o.order_id} data-testid={'pa-order-'+o.order_id}><p>{o.source_type==='PROTECTION'?'持仓保护':'Paper 委托'} {o.order_id} · {orderStates[o.status]??o.status} · 已成交 {o.filled_quantity}/{o.quantity} · 费用 ¥{o.fees}{o.reason?` · ${o.reason}`:''}</p>
        {o.cancel_pending&&<small>撤单已派发，等待最终回执。</small>}{o.can_cancel&&<button data-tone="stop" type="button" disabled={busy} onClick={()=>void command(()=>paCancelOrder(active,o.order_id),'撤单已派发，请核对最终回执')}>撤销剩余委托</button>}</div>)}
      {!!detail.executions.length&&<details><summary>原始接纳收据</summary>{detail.executions.map((e,i)=><p key={i}>{e.receipt.order_id} · 接纳时 {e.receipt.status}，当前状态以上方权威记录为准。</p>)}</details>}
    </article>}
    {active&&state&&!['CANCELLED','STOPPED','FAILED'].includes(state)&&<div className="pa-actions"><button type="button" disabled={busy} onClick={()=>void command(()=>paControl(active,state==='PAUSED'?'resume':'pause'),'账户控制已保存')}>{state==='PAUSED'?'恢复检查':'暂停账户新执行'}</button><button data-tone="stop" type="button" disabled={busy} onClick={()=>void command(()=>paControl(active,'cancel'),'本次分析已取消，普通余单撤销已派发')}>取消本次分析并撤余单</button><small>现有持仓止损止盈继续由 Paper 内核维护。</small></div>}
    {report&&<p data-testid="pa-feedback">对账通过 · 现金 ¥{report.body.financial.cash} · 持仓 {report.body.financial.quantity} · 成交 {report.body.financial.fill_count} 笔 · 费用 ¥{report.body.financial.total_fees} · 已实现盈亏 ¥{report.body.financial.realized_pnl}。归因：{report.body.feedback.next_action==='REVIEW_MANUAL_EDITS'?'复查人工改动':'复查 PA 诊断'}，重新获取 D0 后再分析。</p>}
    {detail&&<details><summary>分析与验收证据</summary>{detail.stages.map(s=><details key={s.stage}><summary>{s.stage==='DIAGNOSIS'?'市场诊断':'交易决策'} · {s.projection_state==='READY'?'已归档核对':'等待归档'}</summary><pre>{JSON.stringify(s.metadata.payload,null,2)}</pre></details>)}<ul>{detail.model_calls.map(c=><li key={c.stage}>{c.stage} · {c.origin} · {c.state} · 费用上界 {c.cost_upper_cny===null?'待核对':`¥${c.cost_upper_cny}`}</li>)}</ul><small>合成行情用于工程验证；对账记录不等同多个实际交易日或真实收益资格。</small></details>}
    </div>
  </details>;
}
