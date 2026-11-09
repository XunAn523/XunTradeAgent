"""Finite template enumeration; search input deliberately excludes holdout."""
from itertools import product
import time

from platforms.factor_hub.domain.formula_evaluator import evaluate_formula, formula_node_count
from platforms.factor_hub.domain.mining_contracts import SearchConfiguration
from platforms.factor_hub.domain.registry import make_formula, formula_identity, formula_text


def template_count(request: SearchConfiguration) -> int:
    if request.engine_id=='alpha_master_rl_qualified_v1':return request.alpha.steps*request.alpha.batch_size
    if request.engine_id=='factor_combination_v1':return len(request.combination.weight_grid)
    total = 0
    for template in request.templates:
        count = 1
        for values in template.parameters.values():
            count *= len(values)
        total += count
    return total


def search_templates(request: SearchConfiguration, search_bars: tuple[dict, ...], *, progress=None, started=None,
                     cancelled=None, memory_check=None, clock=time.monotonic, previous_attempts=0) -> dict:
    """Return raw unvalidated attempts, counting failed and duplicate formulas."""
    if type(previous_attempts) is not int or previous_attempts < 0:
        raise ValueError("previous attempt count must be a nonnegative integer")
    start = clock()
    attempts, identities = [], {}
    state, reason = "SUCCEEDED", None
    for template in request.templates:
        names = sorted(template.parameters)
        for values in product(*(template.parameters[name] for name in names)):
            if cancelled and cancelled():
                state, reason = "CANCELLED", "CANCEL_REQUESTED"
                break
            if (previous_attempts + len(attempts) >= request.budget.max_attempts or clock() - start >= request.budget.max_seconds
                    or (memory_check and not memory_check(request.budget.max_memory_mb))):
                state, reason = "BUDGET_EXHAUSTED", "RESOURCE_BUDGET_EXHAUSTED"
                break
            item = {"sequence": previous_attempts + len(attempts) + 1, "kind": template.kind,
                    "parameters": dict(zip(names, values)), "validation_state": "NOT_RUN"}
            if started:
                started(dict(item))
            try:
                definition = make_formula(template.kind, item["parameters"])
                item.update(definition=definition, formula_hash=formula_identity(definition), formula=formula_text(definition))
                if formula_node_count(template.kind) > request.budget.max_nodes:
                    item.update(state="INVALID", reason="FORMULA_NODE_BUDGET_EXCEEDED")
                elif item["formula_hash"] in identities:
                    item.update(state="STRUCTURAL_DUPLICATE", duplicate_of=identities[item["formula_hash"]])
                else:
                    evaluated = evaluate_formula(definition, search_bars)
                    identities[item["formula_hash"]] = item["sequence"]
                    item.update(state="CANDIDATE", values=list(evaluated.values), valid_mask=list(evaluated.valid_mask),
                                warmup=evaluated.warmup, numeric_reasons=evaluated.reasons)
            except ValueError as exc:
                item.update(state="INVALID", reason="INVALID_FORMULA", message=str(exc))
            attempts.append(item)
            if progress:
                progress(item)
        if state != "SUCCEEDED":
            break
    if clock() - start > request.budget.max_seconds:
        state, reason = "BUDGET_EXHAUSTED", "RESOURCE_BUDGET_EXHAUSTED"
    if cancelled and cancelled():
        state, reason = "CANCELLED", "CANCEL_REQUESTED"
    return {"state": state, "reason": reason, "attempt_count": len(attempts),
            "configured_attempts": template_count(request), "attempts": attempts}
