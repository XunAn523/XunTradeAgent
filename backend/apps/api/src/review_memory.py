"""Run-local retrieval. Only approved summaries may enter the model context."""
import re
from uuid import UUID

from apps.api.src.workflow_overview import action
from platforms.agent_trading_hub.application import chat_knowledge as kb
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.workflow_hub.application import memory_a, memory_pa

# Read the scope and timestamp from PostgreSQL. Never trust the client's tenant,
# server time, retrieved passages, raw status messages or eligibility decisions.
_STATUS = {
    "A": """select state,stage,reason,updated_at,statement_timestamp() as cutoff
        from workflow.runs where tenant_id=$1 and run_id=$2::uuid
        and updated_at <= statement_timestamp()""",
    "PA": """select r.state,r.reason,r.updated_at,statement_timestamp() as cutoff,
        case when r.state='ANALYZING' and not exists(
            select 1 from pa.stage_results where run_id=r.run_id and stage='DIAGNOSIS'
        ) then 'DIAGNOSIS' when r.state in ('OBSERVING','STOPPED') then 'RECONCILIATION'
        else 'DECISION' end as stage
        from pa.runs r join pa.account_bindings b on b.account_id=r.account_id and b.tenant_id=r.tenant_id
        where r.tenant_id=$1 and r.run_id=$2::uuid and b.provider_id='parquet_replay'
        and r.updated_at <= statement_timestamp()""",
}
_HINTS = {
    "factor": "单因子挖掘 开仓 平仓 止盈 止损 角色",
    "combination": "多因子组合 合成 权重",
    "attribution": "回测结果 研究归因 消融 下一轮",
    "close": "收盘 运行反馈 迭代",
    "diagnosis": "趋势 诊断 分析",
    "policy": "政策 人工确认 自动批准 授权",
    "decision": "决策 观望 计划 NO_TRADE",
    "reconciliation": "对账 复盘 反馈",
}
_KINDS = {"A": {"factor", "combination", "attribution", "close"},
          "PA": {"policy", "diagnosis", "decision", "reconciliation"}}


def rank(facts, question, flow, identifier, cutoff):
    """Keep the latest visible fact per role, then rank that bounded set by cosine."""
    latest = {}
    prefix = f"{flow.lower()}:{identifier}:"
    for fact in facts:
        kind = fact["kind"]
        if (kind not in _KINDS[flow] or not fact["key"].startswith(prefix)
                or fact["observed_at"] > cutoff or not re.fullmatch("[0-9a-f]{64}", fact["revision"])):
            continue
        if kind not in latest or latest[kind]["observed_at"] < fact["observed_at"]:
            latest[kind] = fact
    query = kb.embed(question, kb.IDF)

    def score(fact):
        text = " ".join([fact["title"], _HINTS[fact["kind"]], fact["text"]])
        vec = kb.embed(text, kb.IDF)
        return sum(weight * vec.get(term, 0) for term, weight in query.items())

    return sorted(latest.values(), key=lambda item: (-score(item), item["kind"]))[:4]


async def review(pool, flow, run_id, question):
    identifier = str(UUID(str(run_id)))
    status = await pool.fetchrow(_STATUS[flow], LOCAL_TENANT_ID, identifier)
    if not status:
        return []
    cutoff = status["cutoff"]
    module = memory_a if flow == "A" else memory_pa
    facts = await module.collect(pool, identifier, cutoff)
    # A second read prevents joining a previously viewed state to a newer decision.
    current = await pool.fetchrow(_STATUS[flow], LOCAL_TENANT_ID, identifier)
    if not current or current["updated_at"] != status["updated_at"]:
        return []
    if any(not re.fullmatch("[A-Z_]{1,48}", status[field]) for field in ("stage", "state")):
        return []
    stage, state = status["stage"], status["state"]
    next_step = action(flow, state, stage, status["reason"])
    path = f"/workflows?run={identifier}" if flow == "A" else "/research"
    info = dict(tool="memory", label="运行复盘", status="ok", path=path,
                flow=flow, run_id=identifier, checked=cutoff.isoformat())
    items = [dict(info, source=f"{flow} · 运行状态",
                  summary=f"{flow} · {stage} · {state} · {status['updated_at'].isoformat()}。{next_step}")]
    for fact in rank(facts, question, flow, identifier, cutoff):
        version = fact["revision"]
        items.append(dict(info, source=fact["title"], revision=version,
                          observed_at=fact["observed_at"].isoformat(), kind=fact["kind"],
                          summary=f"{fact['title']} · {version[:10]} · {fact['observed_at'].isoformat()}\n{fact['text']}"))
    return items
