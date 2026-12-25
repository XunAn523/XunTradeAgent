"""Read-only, point-in-time summaries of accepted technical workflow A evidence."""
from collections import Counter
from datetime import datetime
from uuid import UUID

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.dispatch_repository import decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID


_ROLES = {"ENTRY": "开仓", "EXIT": "平仓", "TAKE_PROFIT": "止盈", "STOP_LOSS": "止损"}
_TRAIN = "TRAIN_AND_SELECTION_ONLY"
_PAPER = "RUNTIME_ONLY_NO_INDEPENDENT_HOLDOUT"
_TECH = "SYNTHETIC_TECHNICAL"
_TITLES = {"factor": "四角色因子", "combination": "多因子合成", "attribution": "策略回测与归因", "close": "Paper 收盘归因"}

# Start from final stage receipts, never pending attempts. One statement gives
# every join the same snapshot. Only these five projection kinds are eligible.
# In particular we never load holdout results, model calls or trading records.
_SQL = """
select s.stage,s.generation,s.completed_at,s.result,s.result_hash as receipt_hash,
       d.plan_hash,d.snapshot_hash,q.delivery,q.delivery_hash,
       r.result_id,r.metadata,r.metadata_hash,r.result_hash,
       c.set_id,c.role_result_id,c.body as combinations,c.body_hash as combination_hash,
       x.plan_id,x.body as refinement,x.body_hash as refinement_hash,
       f.runtime_result_id,f.body as feedback,f.body_hash as feedback_hash,
       b.binding_id,b.bundle_id,
       array(select t.bundle_hash from workflow.strategy_bundles t
             where t.run_id=s.run_id and t.generation=s.generation
               and t.combination_set_id=c.set_id and t.created_at<=s.completed_at) as bundles
from workflow.runs w
join workflow.steps s on s.run_id=w.run_id
join workflow.study_designs d on d.run_id=w.run_id and d.scope='SYNTHETIC_TECHNICAL'
join market.dataset_snapshots ds on ds.snapshot_id=d.snapshot_id and ds.tenant_id=w.tenant_id
    and ds.snapshot_hash=d.snapshot_hash and ds.created_at<=d.registered_at and ds.state='READY'
join market.dataset_snapshot_members m on m.snapshot_id=ds.snapshot_id
    and m.instrument_id=w.request->>'instrument_id' and m.timeframe='1d'
join workflow.data_requirements q on q.run_id=w.run_id and q.requirement_id=d.requirement_id
    and q.snapshot_id=d.snapshot_id and q.state='READY'
    and q.request->>'instrument_id'=w.request->>'instrument_id'
    and q.request->>'timeframe'='1d' and w.request->>'timeframe'='1d'
    and q.request->>'mode'=w.request->>'mode'
    and q.delivery->>'snapshot_id'=d.snapshot_id::text and q.delivery->>'snapshot_hash'=d.snapshot_hash
left join workflow.research_results r on r.run_id=s.run_id and r.generation=s.generation
    and r.kind=case s.stage when 'FACTOR_SEARCH' then 'ROLE_EVALUATION'
        when 'ASSEMBLY_BACKTEST' then 'BUNDLE_BACKTEST' when 'ATTRIBUTION' then 'BUNDLE_ATTRIBUTION'
        when 'PAPER_RUNNING' then 'PAPER_RUNTIME' when 'RECONCILIATION' then 'RUNTIME_CONTRAST' end
    and r.created_at<=s.completed_at
left join core.analytics_projections p on p.projection_id=r.projection_id and p.tenant_id=w.tenant_id
    and p.kind='workflow-research' and p.aggregate_id=r.result_id::text
    and p.state='READY' and p.published_at<=s.completed_at and p.body_hash=p.source_ref->>'body_hash'
left join workflow.combination_sets c on c.run_id=s.run_id and c.generation=s.generation
    and c.created_at<=s.completed_at
left join workflow.refinement_plans x on x.run_id=s.run_id and x.parent_generation=s.generation
    and s.stage='ATTRIBUTION' and x.created_at<=s.completed_at
left join workflow.paper_bindings b on b.run_id=s.run_id and b.provider_id='parquet_replay'
    and b.instrument_id=w.request->>'instrument_id' and b.timeframe='1d'
    and b.created_at<=s.completed_at and s.stage in ('PAPER_RUNNING','RECONCILIATION')
left join workflow.runtime_feedback_plans f on f.run_id=s.run_id and f.binding_id=b.binding_id
    and s.stage='RECONCILIATION' and f.created_at<=s.completed_at
where w.tenant_id=$1::uuid and w.run_id=$2::uuid and w.request->>'source'='QUANT_STRATEGY'
  and w.created_at<=s.completed_at and d.registered_at<=s.completed_at and q.created_at<=d.registered_at
  and s.state='SUCCEEDED' and s.generation between 0 and least(9,w.generation)
  and s.completed_at<=least($3::timestamptz,statement_timestamp())
  and ((s.stage='COMBINATION' and c.set_id is not null) or p.projection_id is not null)
order by s.generation,s.completed_at,case s.stage when 'FACTOR_SEARCH' then 1 when 'COMBINATION' then 2
    when 'ASSEMBLY_BACKTEST' then 3 when 'ATTRIBUTION' then 4 when 'PAPER_RUNNING' then 5 else 6 end
limit 60
"""


def _checked(value, digest):
    data = decoded(value)
    if not isinstance(data, dict) or canonical_hash(data) != digest:
        raise ValueError("Invalid evidence manifest")
    return data


def _in_scope(row, data):
    return data["plan_hash"] == row["plan_hash"] and data["snapshot_hash"] == row["snapshot_hash"]


def _route(decision):
    action = decision["action"]
    if action == "OBSERVE":
        return "对照证据不足以支持调整，继续观察。"
    if action == "FREEZE":
        return "冻结当前候选，停止调参。"
    if action == "NO_QUALIFIED_CANDIDATE":
        return "没有合格候选，停止本轮研究。"
    target = {"FACTOR_SEARCH": "单因子挖掘", "COMBINATION": "多因子合成"}[action]
    return f"归因回到{target}，目标为{_ROLES[decision['target_role']]}角色，仅供重新研究。"


def _summarize(row, accepted):
    step = _checked(row["result"], row["receipt_hash"])
    refs, disposition = step["references"], step["disposition"]
    stage = row["stage"]
    delivery = _checked(row["delivery"], row["delivery_hash"])
    uses = delivery["frozen_allowed_uses"]
    if (not isinstance(uses, list) or delivery["data_origin"] != "OWNED_SYNTHETIC" or delivery["provider_id"] != "parquet_replay"
            or delivery["checked_for_use"] != "FACTOR" or "FACTOR" not in uses
            or any(datetime.fromisoformat(delivery[field]) > row["completed_at"] for field in ("end_at", "checked_at"))):
        return None
    if disposition not in {"ADVANCE", "NO_QUALIFIED_CANDIDATE", "REFINE_FACTORS", "REFINE_COMBINATION"}:
        return None
    if stage == "COMBINATION":
        data = _checked(row["combinations"], row["combination_hash"])
        if (disposition != "ADVANCE" or refs["combination_set_id"] != str(row["set_id"])
                or refs["combination_set_hash"] != row["combination_hash"]
                or data["version"] != "workflow-combination-set-v1" or data["scope"] != _TECH
                or not _in_scope(row, data) or accepted["roles"][row["role_result_id"]] != data["role_result_hash"]):
            return None
        choices = data["combinations"]
        if not 1 <= len(choices) <= 8:
            return None
        mixed = 0
        for choice in choices:
            part = _checked(choice["descriptor"], choice["combination_hash"])
            if (not _in_scope(row, part) or part["mapping_fit_scope"] != "TRAIN_ONLY"
                    or part["scope"] != _TECH or set(part["roles"]) != set(_ROLES)):
                return None
            mixed += any(len(entries) > 1 for entries in part["roles"].values())
        accepted["set"] = row["set_id"]
        return "combination", f"冻结 {len(choices)} 个四角色组合，其中 {mixed} 个含角色内多因子合成。映射仅拟合训练段。"

    data = _checked(row["metadata"], row["metadata_hash"])
    digest = row["result_hash"]
    if stage == "FACTOR_SEARCH":
        if (disposition not in {"ADVANCE", "NO_QUALIFIED_CANDIDATE"}
                or refs["role_result_id"] != str(row["result_id"]) or refs["role_result_hash"] != digest
                or data["version"] != "workflow-role-factor-v1" or data["qualification"] != "SYNTHETIC_TECHNICAL_ONLY"
                or data["mapping_policy"] not in {"TRAIN_ONLY_NO_LABEL_FIT", "REFIT_ON_NEW_CHILD_TRAIN_ONLY_PARENT_RUNNING_MAPPINGS_UNCHANGED"}
                or not _in_scope(row, data) or len(data["candidates"]) > 16):
            return None
        counts = Counter(item["role"] for item in data["candidates"])
        if not counts.keys() <= _ROLES.keys() or any(set(c["role_reports"]) != {"train", "selection"} for c in data["candidates"]):
            return None
        if disposition == "ADVANCE" and set(counts) == set(_ROLES):
            accepted["roles"][row["result_id"]] = digest
            conclusion = "仅为训练与选择段技术评价。"
        else:
            conclusion = "候选证据不足，未推进合成。"
        return "factor", "、".join(f"{label} {counts[role]} 个" for role, label in _ROLES.items()) + "。" + conclusion

    if stage in {"ASSEMBLY_BACKTEST", "ATTRIBUTION"}:
        if (accepted["set"] != row["set_id"] or data["feedback_scope"] != _TRAIN
                or "BACKTEST" not in uses):
            return None
        if stage == "ASSEMBLY_BACKTEST":
            if (disposition != "ADVANCE" or refs["bundle_backtest_result_id"] != str(row["result_id"])
                    or refs["bundle_backtest_result_hash"] != digest or not _in_scope(row, data)
                    or data["version"] != "workflow-bundle-backtests-v1" or data["scope"] != _TECH):
                return None
            trials = data["trials"]
            if not 1 <= len(trials) <= 8 or {t["bundle_hash"] for t in trials} != set(row["bundles"]):
                return None
            for trial in trials:
                if set(trial) != {"train", "selection", "bundle_hash"}:
                    return None
                for phase in ("train", "selection"):
                    header = trial[phase]["header"]
                    if (header["phase"] != phase or header["scope"] != _TECH or header["feedback_allowed"] is not True
                            or header["bundle_hash"] != trial["bundle_hash"]):
                        return None
            passed = sum(all(t[p]["qualification"]["passed"] is True for p in ("train", "selection")) for t in trials)
            accepted["backtest"] = digest
            return "attribution", f"{len(trials)} 套策略完成训练与选择段回测，{passed} 套通过两段技术门槛。尚无已接纳归因。"

        if (data["backtest_result_hash"] != accepted["backtest"]
                or data["role_result_hash"] != accepted["roles"][row["role_result_id"]]
                or data["selected_bundle_hash"] not in row["bundles"]):
            return None
        if row["generation"] == 0:
            if data["version"] != "workflow-role-ablation-v1" or data["phase"] != "selection" or data["scope"] != _TRAIN:
                return None
        elif data["version"] != "workflow-planned-recheck-v1":
            return None
        if disposition == "ADVANCE":
            if refs["attribution_result_hash"] != digest or refs["bundle_hash"] != data["selected_bundle_hash"]:
                return None
            outcome = _route({"action": "FREEZE"})
            accepted["frozen"] = (refs["bundle_id"], refs["bundle_hash"])
        elif disposition in {"REFINE_FACTORS", "REFINE_COMBINATION"}:
            plan = _checked(row["refinement"], row["refinement_hash"])
            if (refs["refinement_plan_id"] != str(row["plan_id"]) or refs["refinement_plan_hash"] != row["refinement_hash"]
                    or plan["source_attribution_result_hash"] != digest or plan["feedback"]["scope"] != _TRAIN
                    or plan["action"] != data["decision"]["action"] or plan["target_role"] != data["decision"]["target_role"]
                    or plan["action"] != ("FACTOR_SEARCH" if disposition == "REFINE_FACTORS" else "COMBINATION")):
                return None
            outcome = _route(plan)
        elif disposition == "NO_QUALIFIED_CANDIDATE":
            outcome = "没有获准继续优化的候选，本轮停止。"
        else:
            return None
        return "attribution", outcome

    if "PAPER" not in uses or disposition != "ADVANCE" or (str(row["bundle_id"]), data["bundle_hash"]) != accepted["frozen"]:
        return None
    if stage == "PAPER_RUNNING":
        if (data["version"] != "workflow-paper-runtime-window-v1" or data["scope"] != "OWNED_SYNTHETIC_PAPER_RUNTIME"
                or data["feedback_scope"] != _PAPER or data["feedback_allowed"] is not True or data["reconciled"] is not True
                or data["clock_evidence"] != "WALL_CLOCK_ONLY" or data["actual_session_count"] != 3
                or datetime.fromisoformat(data["end_close"]) > row["completed_at"]
                or refs["binding_id"] != str(row["binding_id"]) or data["binding_id"] != refs["binding_id"]
                or refs["runtime_result_id"] != str(row["result_id"]) or refs["runtime_result_hash"] != digest):
            return None
        accepted["runtime"] = (row["result_id"], digest)
        return "close", "Paper 已对账 3 个自然收盘，尚无已接纳对照归因。"
    if stage == "RECONCILIATION":
        plan = _checked(row["feedback"], row["feedback_hash"])
        if (data["version"] != "workflow-runtime-contrast-v1" or data["scope"] != _PAPER
                or data["decision"]["scope"] != _PAPER or plan["scope"] != _PAPER
                or refs["runtime_contrast_result_id"] != str(row["result_id"])
                or refs["runtime_feedback_plan_hash"] != row["feedback_hash"]
                or data["feedback_plan_hash"] != row["feedback_hash"]
                or accepted["runtime"] != (row["runtime_result_id"], plan["runtime_result_hash"])):
            return None
        return "close", "Paper 3 个自然收盘已对账。" + _route(data["decision"])
    return None


async def collect(pool, run_id: str, as_of: datetime) -> list[dict]:
    """Emit at most four fixed-vocabulary summaries per generation, never raw evidence."""
    if as_of.utcoffset() is None:
        raise ValueError("A timezone-aware cutoff is required")
    identifier = str(UUID(str(run_id)))
    rows = await pool.fetch(_SQL, LOCAL_TENANT_ID, identifier, as_of)
    output, generations, roles = {}, {}, {}
    for row in rows:
        generation = row["generation"]
        if row["completed_at"] > as_of:
            continue
        try:
            result = _summarize(row, generations.setdefault(generation, {"roles": roles}))
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError, RecursionError):
            # An incompatible or corrupt manifest cannot become a memory or a prompt.
            continue
        if not result:
            continue
        kind, text = result
        key = f"a:{identifier}:{generation}:{kind}"
        if kind == "attribution" and key in output:
            text = output[key]["text"].removesuffix("尚无已接纳归因。") + text
        output[key] = {
            "key": key, "kind": kind, "path": "/workflows",
            "title": f"第 {generation + 1} 轮 · {_TITLES[kind]}",
            "text": text if text.startswith("合成行情") else "合成行情模拟研究。" + text,
            "observed_at": row["completed_at"],
            "revision": canonical_hash([key, row["receipt_hash"], text]),
        }
    return list(output.values())
