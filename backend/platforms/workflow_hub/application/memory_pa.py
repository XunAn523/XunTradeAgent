"""Read-only, point-in-time PA evidence. No generation, approvals or ledger replay."""
from datetime import datetime
from uuid import UUID

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.workflow_hub.application.pa_management import PAManagement
from platforms.workflow_hub.application.pa_plans import checked
from platforms.workflow_hub.domain.pa_plans import PAAutoPolicy


# Select only the run's requested policy. A later account-wide policy, current
# plan pointer or current run state must not be mistaken for earlier evidence.
_RUN = """
select r.run_id, r.created_at, r.account_id, r.prompt_version, r.model_configuration_hash,
       r.request->>'approval_mode' as mode, r.request#>>'{model,origin}' as origin,
       b.instrument_id, case when r.updated_at <= $3 then r.state end as state,
       case when r.updated_at <= $3 then r.updated_at end as state_at,
       p.body,p.policy_hash,p.qualification,p.qualification_hash,v.created_at as revoked_at,
       used.total,used.last_at
from pa.runs r
join pa.account_bindings b on b.account_id=r.account_id and b.tenant_id=r.tenant_id
join trading.accounts a on a.account_id=b.account_id and a.tenant_id=b.tenant_id
join market.dataset_snapshots ds on ds.snapshot_id=r.snapshot_id and ds.tenant_id=r.tenant_id
     and ds.snapshot_hash=r.snapshot_hash and ds.created_at <= $3
left join pa.auto_policies p on p.account_id=r.account_id
     and p.policy_id::text=r.request->>'policy_id' and p.created_at <= r.created_at
left join pa.policy_revocations v on v.policy_id=p.policy_id and v.created_at <= $3
left join lateral (
    select count(*) as total, max(created_at) as last_at from pa.approvals
    where policy_id=p.policy_id and created_at <= $3
) used on true
where r.run_id=$1::uuid and r.tenant_id=$2::uuid and r.created_at <= $3
  and b.provider_id='parquet_replay' and a.broker_id='paper_simulator'
  and b.instrument_id=r.request->>'instrument_id'
  and r.model_configuration_hash=r.request#>>'{model,configuration_hash}'
  and r.prompt_version=r.request#>>'{model,prompt_version}'
"""

# Use the accepted stage, not the provider's raw response. In particular a
# successful transport alone is not a validated diagnosis or decision.
_STAGES = """
select s.stage, s.result_hash, greatest(s.created_at,p.published_at) as visible_at,
       s.metadata#>>'{payload,trend,direction}' as direction,
       s.metadata#>>'{payload,trade_action}' as action, c.origin as transport,
       plan.revision,plan.created_at as plan_at,plan.expires,ap.mode as approval,
       ap.created_at as approved_at
from pa.stage_results s join pa.runs r using(run_id)
join core.analytics_projections p on p.projection_id=s.projection_id
     and p.tenant_id=r.tenant_id and p.kind='pa-analysis' and p.aggregate_id=s.result_id::text
     and p.state='READY' and p.published_at <= $3 and p.created_at <= $3
     and p.series_counts->>'stages'='1' and p.body_hash=p.source_ref->>'body_hash'
left join pa.model_calls c on c.run_id=s.run_id and c.stage=s.stage
     and c.state='SUCCEEDED' and c.completed_at <= s.created_at and c.response_hash is not null
left join lateral (
    select d.plan_id,d.revision,d.created_at,d.plan_hash,d.body->>'valid_until' as expires
    from pa.plan_versions d where d.run_id=s.run_id and s.stage='DECISION'
      and d.analysis_evidence_hash=s.result_hash and d.created_at <= $3
      and d.body->>'action'=s.metadata#>>'{payload,trade_action}'
    order by d.revision desc limit 1
) plan on true
left join pa.approvals ap on ap.run_id=r.run_id and ap.plan_id=plan.plan_id
     and ap.plan_hash=plan.plan_hash and ap.created_at <= $3
where s.run_id=$1::uuid and r.tenant_id=$2::uuid and s.created_at <= $3
  and s.stage in ('DIAGNOSIS','DECISION')
  and s.metadata->>'version'='pa-analysis-stage-v1'
  and s.metadata->>'run_id'=r.run_id::text and s.metadata->>'stage'=s.stage
  and s.metadata->>'origin'=r.request#>>'{model,origin}'
  and s.metadata->>'snapshot_hash'=r.snapshot_hash
  and s.metadata->>'model_configuration_hash'=r.model_configuration_hash
  and s.metadata->>'account_context_hash'=r.account_context_hash
  and s.metadata->>'prompt_version'=r.prompt_version
  and s.metadata @> '{"live_qualified":false,"real_alpha_qualified":false}'
order by case s.stage when 'DIAGNOSIS' then 1 else 2 end
"""

# The full reconciliation includes quantities, cash, positions and orders.
# Reduce it inside PostgreSQL to a review category and an unresolved flag.
_RECONCILIATION = """
select f.body_hash,greatest(f.created_at,p.published_at) as visible_at,
       f.body->>'observed_at' as observed, f.body#>>'{feedback,next_action}' as review,
       exists(select from jsonb_array_elements(f.body->'orders') entry
              where coalesce(entry->>'status','') not in ('FILLED','CANCELLED','REJECTED','EXPIRED')) as pending
from pa.reconciliations f join pa.runs r using(run_id)
join core.analytics_projections p on p.projection_id=f.projection_id and p.tenant_id=r.tenant_id
     and p.kind='pa-analysis' and p.aggregate_id=f.reconciliation_id::text
     and p.state='READY' and p.published_at <= $3 and p.created_at <= $3
     and p.series_counts->>'reconciliations'='1' and p.body_hash=p.source_ref->>'body_hash'
where f.run_id=$1::uuid and r.tenant_id=$2::uuid and f.created_at <= $3
  and f.body->>'run_id'=r.run_id::text and f.body->>'account_id'=r.account_id::text
  and jsonb_typeof(f.body->'orders')='array'
  and f.body @> '{"version":"pa-reconciliation-v1","live_qualified":false,"real_alpha_qualified":false,
    "feedback":{"status":"DESCRIPTIVE_ONLY","automatic_prompt_change":false,"automatic_risk_change":false}}'
order by f.created_at desc,f.reconciliation_id desc limit 1
"""

_TREND = {"BULLISH": "偏强", "BEARISH": "偏弱", "NEUTRAL": "中性"}
_REVIEW = {"REVIEW_MANUAL_EDITS": "复核人工调整", "REVIEW_PA_DIAGNOSIS": "复核原始诊断"}


def _fact(run, kind, title, text, at, identity):
    return {
        "key": f"pa:{run['run_id']}:{kind}", "kind": kind, "title": title,
        "text": "仅限 Paper 合成行情复盘。" + text, "path": "/research", "observed_at": at,
        "revision": canonical_hash([identity, text, at.isoformat()]),
    }


def _policy(run, as_of):
    at = run["created_at"]
    if run["mode"] == "HUMAN_CONFIRMED":
        return _fact(run, "policy", "PA 人工确认规则",
                     "需要人工确认当前计划版本，修改后须重新核验。NO_TRADE 不进入确认。", at, "human-v1")
    if run["mode"] != "AUTO" or run["body"] is None:
        return None
    try:
        rule = PAAutoPolicy.model_validate(checked(run, "body", "policy_hash"))
        PAManagement.validate_qualification(checked(run, "qualification", "qualification_hash"), rule)
    except (TypeError, ValueError, AttributeError, KeyError):
        return None
    if (str(rule.account_id) != str(run["account_id"]) or rule.instrument_id != run["instrument_id"]
            or rule.prompt_version != run["prompt_version"]
            or rule.model_configuration_hash != run["model_configuration_hash"]):
        return None
    if run["revoked_at"]:
        text, at = "自动政策已撤销，原规则失效。", max(at, run["revoked_at"])
    elif rule.valid_until <= as_of:
        text, at = "自动政策已过期，原规则失效。", max(at, rule.valid_until)
    elif run["total"] >= rule.maximum_plans:
        text, at = "自动政策可用次数已耗尽。", max(at, run["last_at"])
    else:
        text = "自动政策在有效期内。仅适用于原始计划，须另行核验范围、额度与风险。复盘不授予执行权限。"
    return _fact(run, "policy", "PA 自动确认规则", text, at, run["policy_hash"])


def _decision(run, row, as_of):
    at = max(row["visible_at"], row["plan_at"] or row["visible_at"])
    if row["action"] == "NO_TRADE":
        return "NO_TRADE，保持观望，不进入确认或执行。", at
    if row["action"] not in {"ENTER_LONG", "REDUCE_LONG", "EXIT_LONG", "CANCEL_ORDER"}:
        return None
    if run["state"] in {"PAUSED", "CANCELLED", "FAILED", "STOPPED"}:
        return "本次流程已暂停或终止，不能据此执行。", max(at, run["state_at"])
    if row["revision"] is None:
        return "决策阶段已接纳，计划尚未确认，状态未决。", at
    expires = datetime.fromisoformat(row["expires"])
    if expires.utcoffset() is None:
        return None
    if expires <= as_of:
        return "计划已过期，不能再作为有效计划。", max(at, expires)
    if not row["approved_at"]:
        return "计划待确认，状态未决。", at
    mode = "人工" if row["approval"] == "HUMAN_CONFIRMED" else "自动"
    return f"计划已有{mode}确认记录，执行结果需另行对账。", max(at, row["approved_at"])


async def collect(pool, run_id: str, as_of: datetime) -> list[dict]:
    """At most four fixed-vocabulary facts, all from the same read-only snapshot."""
    if as_of.utcoffset() is None:
        raise ValueError("PA_MEMORY_AWARE_TIME_REQUIRED")
    identifier = UUID(str(run_id))
    async with pool.acquire() as conn, conn.transaction(isolation="repeatable_read", readonly=True):
        as_of = await conn.fetchval("select least($1::timestamptz,transaction_timestamp())", as_of)
        args = (identifier, LOCAL_TENANT_ID, as_of)
        run = await conn.fetchrow(_RUN, *args)
        if not run or run["origin"] not in {"LLM_API", "DETERMINISTIC_FIXTURE"}:
            return []
        stages = await conn.fetch(_STAGES, *args)
        reconciliation = await conn.fetchrow(_RECONCILIATION, *args)
    policy = _policy(run, as_of)
    facts = [policy] if policy else []
    diagnosed_at = None
    for row in stages:
        if row["visible_at"] > as_of or (run["origin"] == "LLM_API" and row["transport"] is None):
            continue
        real = run["origin"] == row["transport"] == "LLM_API"
        origin = "真实模型调用。" if real else "确定性替身，非真实模型结论。"
        if row["stage"] == "DIAGNOSIS" and row["direction"] in _TREND:
            text = f"已接纳的趋势诊断为{_TREND[row['direction']]}。"
            facts.append(_fact(run, "diagnosis", "PA 诊断", origin + text, row["visible_at"], row["result_hash"]))
            diagnosed_at = row["visible_at"]
        elif row["stage"] == "DECISION" and diagnosed_at and diagnosed_at <= row["visible_at"]:
            try:
                decision = _decision(run, row, as_of)
            except (TypeError, ValueError):
                continue
            if decision:
                text, at = decision
                facts.append(_fact(run, "decision", "PA 决策状态", origin + text, at, row["result_hash"]))
    if reconciliation and reconciliation["visible_at"] <= as_of and reconciliation["review"] in _REVIEW:
        try:
            observed = datetime.fromisoformat(reconciliation["observed"])
        except (ValueError, TypeError):
            return facts
        if observed.utcoffset() is not None and observed <= as_of:
            state = ("本轮仍有未决委托。" if reconciliation["pending"]
                     else "本轮对账未见未结委托，不能据此认定已平仓或保护已解除。")
            review = _REVIEW[reconciliation["review"]]
            text = f"已记录描述性对账。{state}建议{review}，不自动改写提示词或风控。"
            facts.append(_fact(run, "reconciliation", "PA 对账复盘", text,
                               max(observed, reconciliation["visible_at"]), reconciliation["body_hash"]))
    return facts
