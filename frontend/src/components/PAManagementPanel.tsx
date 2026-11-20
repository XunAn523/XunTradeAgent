import { useEffect,useState } from 'react';
import { useSerialPolling } from '../hooks/useSerialPolling';
import { paManagement,paRequestExtension,paRequestLink,paRequestPolicy,paRevokePolicy,type PAManagementData } from '../services/paWorkflowApi';

const labels:Record<string,string>={ PENDING_REVIEW:'待操作者审阅',APPROVED:'已批准',REJECTED:'已拒绝',ACTIVE:'有效',EXPIRED:'已到期',REVOKED:'已撤销',EXHAUSTED:'批准次数已用完',
  LINK_MODEL:'关联模型预算',EXTEND_PA_ACTIVITIES:'追加 PA 活动次数',AUTO_POLICY:'自动执行政策' };
const errors:Record<string,string>={ PA_EXTENSION_REVISION_CHANGED:'额度版本已更新，请刷新后重新提交申请',PA_MODEL_LINK_REQUIRES_ANALYZING:'当前活动不处于待关联模型阶段',PA_UNKNOWN_MODEL_RESULT_NO_RETRY:'原模型结果仍待核对，不能借重新关联重试',PA_MODEL_PROVIDER_DIFFERS:'当前模型与原授权的服务不一致' };
function expiryDefault(){const d=new Date(Date.now()+3600000);d.setMinutes(d.getMinutes()-d.getTimezoneOffset());return d.toISOString().slice(0,16);}
export default function PAManagementPanel({runId,accountId,onChanged}:{runId:string;accountId:string;onChanged:()=>Promise<void>}){
  const [data,setData]=useState<PAManagementData|null>(null),[grant,setGrant]=useState(''),[busy,setBusy]=useState(false),[error,setError]=useState(''),[notice,setNotice]=useState('');
  const [additional,setAdditional]=useState('1'),[reason,setReason]=useState('在原累计金额内提交下一轮 PA 研究申请');
  const [notional,setNotional]=useState('100000'),[loss,setLoss]=useState('2000'),[plans,setPlans]=useState('1'),[until,setUntil]=useState(expiryDefault),[actions,setActions]=useState(['ENTER_LONG']);
  async function reload(signal?:AbortSignal){const value=await paManagement(runId,signal);if(!signal?.aborted)setData(value);}
  useEffect(()=>{const c=new AbortController();void reload(c.signal).catch((e:Error)=>{if(!c.signal.aborted)setError(e.message);});return()=>c.abort();},[runId]);
  useEffect(()=>{if(data&&!data.budgets.some(b=>b.grant_id===grant))setGrant(data.budgets[0]?.grant_id??'');},[data,grant]);
  useSerialPolling('pa-management:'+runId,async signal=>{await reload(signal);},()=>5000);
  const budget=data?.budgets.find(b=>b.grant_id===grant);
  async function command(work:()=>Promise<unknown>,message:string){if(busy)return;setBusy(true);setError('');setNotice('');try{await work();await reload();await onChanged();setNotice(message);}catch(e){setError(e instanceof Error?e.message:'管理操作失败，请重试原操作');}finally{setBusy(false);}}
  const validReason=reason.trim().length>=3;
  return <details className="pa-management" data-testid="pa-management"><summary>预算与自动政策管理</summary>
    <p>变更先提交申请，由持有原授权的本机操作者审阅后生效。申请不会立即增加次数或启用自动执行。</p>
    {error&&<p role="alert" className="pa-error">{errors[error]??error}</p>}{notice&&<p role="status" data-testid="pa-management-notice">{notice}</p>}
    <div className="pa-controls"><label>原模型授权<select aria-label="PA 原模型授权" value={grant} onChange={e=>setGrant(e.target.value)}><option value="">尚无可用授权</option>{data?.budgets.map(b=><option key={b.grant_id} value={b.grant_id}>{b.provider_id} · {b.grant_id.slice(-8)}</option>)}</select></label></div>
    {budget&&<div data-testid="pa-budget"><p>累计上限 ¥{Number(budget.authorized_cny).toFixed(2)} · 费用上界 ¥{Number(budget.committed_cny).toFixed(6)} · 在途预留 ¥{Number(budget.reserved_cny).toFixed(6)} · 未预留余额 ¥{Number(budget.remaining_cny).toFixed(6)}</p>
      <p>活动 {budget.activities}/{budget.activity_limit} · 模型请求 {budget.model_calls}/{budget.max_model_requests} · 未决调用 {budget.unresolved_calls} · 原 A 活动上限 {budget.base_activity_limit}</p>
      <small>费用为估算上界，尚未等同供应商账单；未知费用预留保持。追加权限仅覆盖 PA 活动，金额、模型请求与回测沿用原合同。</small>
      {runId&&<p>本活动预算：{data?.authorization?.grant_id?'已关联原授权':data?.authorization?.reason==='PA_MODEL_BUDGET_REQUIRED'?'等待关联':'尚未关联／等待数据检查'}</p>}
      <label className="pa-objective">申请或撤销原因<input aria-label="PA 管理原因" value={reason} maxLength={500} onChange={e=>setReason(e.target.value)}/></label>
      <div className="pa-controls"><button type="button" disabled={busy||!validReason||!runId||data?.authorization?.state!=='ANALYZING'||Boolean(data?.authorization?.grant_id)} onClick={()=>void command(()=>paRequestLink(grant,runId,reason),'模型关联申请已提交，等待操作者审阅')}>申请关联本活动预算</button>
        <label>追加 PA 活动数<input aria-label="追加 PA 活动数" type="number" min="1" max="8" step="1" value={additional} onChange={e=>setAdditional(e.target.value)}/></label>
        <button type="button" disabled={busy||!validReason||!Number.isInteger(Number(additional))||Number(additional)<1||Number(additional)>8} onClick={()=>void command(()=>paRequestExtension(grant,budget.revision,Number(additional),reason),'活动次数申请已提交，原额度暂未改变')}>提交次数变更申请</button></div>
      <details><summary>申请自动执行政策</summary><p>政策绑定当前选择的专属账户。技术资格证据由操作者审核；页面不能自行声明合格。</p>
        <div className="pa-controls"><label>名义金额上限<input aria-label="PA 政策金额上限" type="number" min="0.01" max="100000" step="0.01" value={notional} onChange={e=>setNotional(e.target.value)}/></label>
          <label>止损风险上限<input aria-label="PA 政策风险上限" type="number" min="0.01" max="2000" step="0.01" value={loss} onChange={e=>setLoss(e.target.value)}/></label>
          <label>最多批准次数<input aria-label="PA 政策批准次数" type="number" min="1" max="8" value={plans} onChange={e=>setPlans(e.target.value)}/></label>
          <label>有效至<input aria-label="PA 政策有效期" type="datetime-local" value={until} onChange={e=>setUntil(e.target.value)}/></label></div>
        <div className="pa-controls">{[['ENTER_LONG','开仓'],['REDUCE_LONG','减仓'],['EXIT_LONG','平仓'],['CANCEL_ORDER','普通撤单']].map(([id,label])=><label key={id}><input type="checkbox" checked={actions.includes(id)} onChange={e=>setActions(old=>e.target.checked?[...old,id]:old.filter(v=>v!==id))}/>{label}</label>)}</div>
        <button type="button" disabled={busy||!accountId||!validReason||!actions.length||Number(notional)<=0||Number(notional)>100000||Number(loss)<=0||Number(loss)>2000||!Number.isInteger(Number(plans))||Number(plans)<1||Number(plans)>8||!Number.isFinite(new Date(until).getTime())} onClick={()=>void command(()=>paRequestPolicy({grant_id:grant,account_id:accountId,actions,maximum_notional:notional,maximum_loss:loss,maximum_plans:Number(plans),valid_until:new Date(until).toISOString(),reason}),'自动政策申请已提交，尚未启用')}>提交自动政策申请</button>
      </details>
    </div>}
    <details><summary>申请与审核记录</summary>{!data?.requests.length&&<p>暂无申请。</p>}{data?.requests.map(r=><p key={r.request_id} data-testid={'pa-management-request-'+r.request_id}>{labels[r.kind]??r.kind} · {labels[r.state]??r.state} · {r.request_id}<br/>{r.payload.reason}{r.result?` · 审阅：${r.result.reason}`:''}</p>)}</details>
    <details><summary>已有自动政策与撤销</summary>{!data?.policies.length&&<p>暂无已登记政策。</p>}{data?.policies.map(p=><div key={p.policy_id} data-testid={'pa-policy-'+p.policy_id}><p>{p.policy_id} · {labels[p.state]??p.state} · 批准 {p.used}/{p.body.maximum_plans} · 有效至 {new Date(p.body.valid_until).toLocaleString()}</p><p>账户 {p.account_id} · {p.body.instrument_id} · 动作 {p.body.actions.join(' / ')}<br/>金额上限 ¥{p.body.maximum_notional} · 止损风险 ¥{p.body.maximum_loss}<br/>模型 {p.body.model_configuration_hash} · 提示词 {p.body.prompt_version}</p>{p.can_revoke&&<button type="button" disabled={busy||!validReason} onClick={()=>void command(()=>paRevokePolicy(p.policy_id,reason),'政策已撤销，普通余单撤销已派发，持仓保护继续')}>撤销此自动政策</button>}</div>)}</details>
  </details>;
}
