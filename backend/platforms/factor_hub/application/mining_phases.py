"""Compute-only search and validation. All data is supplied as bounded values."""
from datetime import datetime

from platforms.factor_hub.domain.evaluation import compare_duplicate, independent_validation, selection_evaluation
from platforms.factor_hub.domain.registered_evaluation import evaluate_formula
from platforms.factor_hub.domain.mining_contracts import SearchConfiguration,canonical_hash
from platforms.factor_hub.domain.registry import formula_identity,validate_formula_definition
from platforms.factor_hub.domain.template_search import search_templates


def _fields(payload,expected):
    if set(payload)!=set(expected):
        raise ValueError("compute phase input contains missing or unregistered capabilities")


def _search_scope(payload):
    _fields(payload,{"configuration","bars","split","expected_opens","reference_manifest","previous_attempts"})
    config=SearchConfiguration.model_validate(payload["configuration"])
    split=payload["split"]
    if set(split)!={"train","validation"}:
        raise PermissionError("search cannot receive holdout labels")
    end=split["validation"].get("end_exclusive")
    if end is None:
        raise PermissionError("search requires an explicit end before holdout")
    end=datetime.fromisoformat(end)
    if (any(datetime.fromisoformat(bar["open_time"])>=end for bar in payload["bars"])
            or any(datetime.fromisoformat(value)>=end for value in payload["expected_opens"])):
        raise PermissionError("search input exceeds its pre-holdout data capability")
    if len(payload["bars"])>10000 or len(payload["reference_manifest"])>5000:
        raise ValueError("search input exceeds its configured series/reference bound")
    return config


def search_phase(payload,*,progress=None,searcher=None):
    config=_search_scope(payload)
    bars=tuple(payload["bars"])
    indices=[sample["index"] for sample in payload["split"]["validation"]["samples"]]
    references=[]
    for reference in payload["reference_manifest"]:
        definition=validate_formula_definition(reference["definition"])
        if formula_identity(definition)!=reference["formula_hash"]:
            raise ValueError("frozen reference formula identity mismatch")
        if config.engine_id!='factor_combination_v1':
            references.append(({key:reference[key] for key in ("factor_id","revision","formula_hash")},
                               list(evaluate_formula(definition,bars).values)))
    selected=[]
    def completed(item):
        if item["state"]=="CANDIDATE":
            evaluation=selection_evaluation(item["values"],payload["split"],config.validation,bars=bars,
                execution=config.execution,expected_opens=payload["expected_opens"])
            item["selection"]=evaluation
            item["status"]="SELECTED" if evaluation["passed_selection"] else "REJECTED_SELECTION"
            item["duplicate_comparisons"]=[]
            if evaluation["passed_selection"]:
                for reference,values in references:
                    # A repeated formula is a new snapshot study, not a new identity.
                    if reference["formula_hash"]==item["formula_hash"]:
                        continue
                    comparison=compare_duplicate(item["values"],values,indices,
                        threshold=config.validation.duplicate_abs_correlation,
                        minimum_pairs=config.validation.minimum_duplicate_pairs)
                    item["duplicate_comparisons"].append({"reference":reference,**comparison})
                    if comparison["duplicate"]:
                        item["status"]="NUMERIC_DUPLICATE"
                        break
            if item["status"]=="SELECTED":
                selected.append({"sequence":item["sequence"],"formula_hash":item["formula_hash"],
                    "definition":item["definition"],"selection":evaluation})
                references.append(({"factor_id":None,"revision":None,"formula_hash":item["formula_hash"],
                                    "trial_sequence":item["sequence"]},item["values"]))
        else:
            item["status"]=item["state"]
        if progress:
            summary={key:value for key,value in item.items() if key not in {"values","valid_mask","selection","duplicate_comparisons"}}
            if "selection" in item:
                selection=item["selection"]
                summary["selection_summary"]={key:selection[key] for key in ("passed_selection","reasons","mapping","protocol_hash")}
                summary["selection_summary"].update({key:{name:value for name,value in selection[key].items() if name!="indices"}
                    for key in ("train","validation")})
                cost=selection.get("validation_cost")
                summary["selection_summary"]["validation_cost"]=cost.get("metrics",cost) if cost else None
                summary["duplicate_summary"]=[{key:value for key,value in comparison.items() if key!="indices"}
                    for comparison in item["duplicate_comparisons"] if comparison["duplicate"]]
            progress({"type":"DONE","trial":summary})
    if config.engine_id=='alpha_master_rl_qualified_v1' and searcher is None:
        raise PermissionError('Qualified AlphaMaster requires the registered optional runtime')
    if config.engine_id=='factor_combination_v1':
        from functools import partial
        from platforms.factor_hub.domain.factor_combination import search
        searcher=partial(search,context=payload)
    result=(searcher or search_templates)(config,bars,previous_attempts=payload["previous_attempts"],progress=completed,
        started=(lambda item:progress({"type":"START","trial":item})) if progress else None)
    return {**result,"selected":selected,"selection_hash":canonical_hash(selected),
            "selection_scope":"TRAIN_VALIDATION_ONLY","configuration_hash":config.request_hash()}


def validation_phase(payload):
    _fields(payload,{"configuration","bars","split","expected_opens","snapshot_hash","preflight_ready",
                     "trial_count","selected","selection_hash","holdout_access"})
    config=SearchConfiguration.model_validate(payload["configuration"])
    if payload["selection_hash"]!=canonical_hash(payload["selected"]):
        raise ValueError("candidate set changed after the immutable freeze")
    access=payload["holdout_access"]
    if access.get("state") not in {"GRANTED","READ"} or access.get("prior_seen"):
        # No score is computed for a previously exposed holdout.
        return {"state":"REJECTED","reason":"HOLDOUT_PREVIOUSLY_SEEN","reports":[],
                "selection_hash":payload["selection_hash"]}
    reports=[]
    for selected in payload["selected"]:
        if formula_identity(selected["definition"])!=selected["formula_hash"]:
            raise ValueError("frozen formula identity mismatch")
        values=list(evaluate_formula(selected["definition"],tuple(payload["bars"])).values)
        report=independent_validation(values=values,bars=tuple(payload["bars"]),split=payload["split"],
            frozen=selected["selection"],expected_frozen_hash=canonical_hash(selected["selection"]),
            protocol=config.validation,execution=config.execution,snapshot_hash=payload["snapshot_hash"],
            preflight_ready=payload["preflight_ready"],trial_count=payload["trial_count"],expected_opens=payload["expected_opens"])
        reports.append({"sequence":selected["sequence"],"formula_hash":selected["formula_hash"],"definition":selected["definition"],
            "report":report,"values":values})
    return {"state":"SUCCEEDED","reports":reports,"selection_hash":payload["selection_hash"]}
