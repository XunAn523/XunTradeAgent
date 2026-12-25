"""A read-only landing page summary. Workflow status is not trading authority."""
import os
import re

from platforms.agent_trading_hub.application import chat_knowledge as kb
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID


_A = """select run_id,state,stage,reason,updated_at from workflow.runs
    where tenant_id=$1 order by created_at desc, run_id desc limit 1"""
# The diagnosis row is written before its projection has been verified. Only
# the durable decision dispatch proves that PAAnalysis validated that projection.
PA_STAGE = """case
    when r.state='ANALYZING' and not exists (
        select from core.dispatch_tasks t where t.tenant_id=r.tenant_id
        and t.kind='pa-workflow' and t.aggregate_id=r.run_id::text
        and t.idempotency_key=r.run_id::text || ':DECISION'
        and t.payload->>'phase'='DECISION' and t.payload->>'request_id'=r.run_id::text
    ) then 'DIAGNOSIS'
    when r.state in ('OBSERVING','STOPPED') then 'RECONCILIATION'
    else 'DECISION' end"""
_PA = f"""select r.run_id,coalesce(r.state,d.state) as state,
    case when r.run_id is null then 'DATA_CHECK'
         else {PA_STAGE} end as stage,
    case when r.run_id is null then d.reason else r.reason end as reason,
    greatest(r.updated_at,d.updated_at) as updated_at
    from pa.data_requests d full join pa.runs r
        on r.tenant_id=d.tenant_id and r.run_id=d.request_id
    where coalesce(d.tenant_id,r.tenant_id)=$1
    order by coalesce(d.created_at,r.created_at) desc, coalesce(d.request_id,r.run_id) desc limit 1"""


def action(flow, state, stage, reason):
    if state == "DISABLED":
        return "当前部署未启用此流程。"
    if state == "NO_RUN":
        return ("在量化工作流核对合成数据范围并新建研究。" if flow == "A"
                else "在 Agent 研究中确认模拟环境与审批方式。")
    if flow == "PA" and state in {"STOPPED", "OBSERVING"} and reason == "PA_NO_TRADE":
        return "保留观望结论并核对本轮对账。观望不计作自然开平仓往返。"
    if state in {"CANCELLED", "STOPPED", "FAILED", "PAUSED"}:
        return "检查最后一份回执与阻断原因，避免重复提交。"
    if state in {"COMPLETED", "NO_QUALIFIED_CANDIDATE"}:
        return "核对研究结论与资格，完成本轮不代表双流程验收通过。"
    if state == "BUDGET_EXHAUSTED" or "BUDGET" in (reason or ""):
        return "等待独立预算授权。问答配置不会授权工作流收费。"
    if flow == "A" and reason == "ROLE_PROJECTION_PENDING":
        return "因子结果正在等待时序投影核对，暂不重复提交计算。"
    if flow == "A" and reason == "ROLE_COMPUTE_REVIEW_REQUIRED":
        return "因子计算需要人工复核，请检查计算回执与输入版本。"
    if state == "WAITING_APPROVAL":
        return "核对计划版本与有效期，审批前不执行。"
    if stage == "DATA_CHECK" or state == "WAITING_DATA":
        return "核对数据来源、区间、时间与用途，等待冻结交付。"
    if stage == "INDEPENDENT_VALIDATION" or "HOLDOUT" in (reason or ""):
        return "核对独立留出窗口。已使用的样本不能再次作为盲测。"
    if stage in {"PAPER_RUNNING", "RECONCILIATION"} or state == "OBSERVING":
        return ("检查实际收盘、投影和对照归因。" if flow == "A"
                else "核对最新对账和自然往返，不能以受控成交代替。")
    return "打开活动详情，检查当前阶段的输入和最新回执。"


def describe(flow, enabled, row):
    state = row["state"] if row else ("NO_RUN" if enabled else "DISABLED")
    stage = row["stage"] if row else ""
    reason = row["reason"] if row else None
    if reason and not re.fullmatch(r"[A-Z][A-Z0-9_]{0,119}", reason):
        reason = "DETAILS_REQUIRED"
    return dict(flow=flow, enabled=enabled, run_id=row["run_id"] if row else None,
                state=state, stage=stage, reason=reason, updated_at=row["updated_at"] if row else None,
                next_step=action(flow, state, stage, reason))


async def overview(pool, *, quant, pa):
    flows = []
    ready = False
    if pool is not None:
        async with pool.acquire() as conn, conn.transaction(isolation="repeatable_read", readonly=True):
            for flow, enabled, sql in (("A", quant, _A), ("PA", pa, _PA)):
                row = await conn.fetchrow(sql, LOCAL_TENANT_ID) if enabled else None
                flows.append(describe(flow, enabled, row))
            if await conn.fetchval("select to_regclass('core.chat_knowledge_releases') is not null"):
                ready = bool(await conn.fetchval("""
                    select k.chunk_count=$2 and k.dimension_count=$3 and k.space=$4
                       and (select count(distinct chunk_id) from core.chat_knowledge_vectors
                            where revision=k.revision) = k.chunk_count
                    from core.chat_knowledge_releases k where k.revision=$1
                """, kb.REVISION, len(kb.TEXTS), len(kb.IDF), kb.SPACE))
    else:
        if quant or pa:
            raise RuntimeError("Enabled workflows require PostgreSQL")
        flows = [describe(flow, False, None) for flow in ("A", "PA")]
    return {"environment": os.getenv("EXECUTION_MODE", "disabled").upper(), "live_supported": False,
            "flows": flows, "knowledge": {"revision": kb.REVISION, "ready": ready,
                                         "chunks": len(kb.TEXTS) if ready else 0}}
