"""Train-only mapping, time-series correlations and independent gate reports."""
from __future__ import annotations

import math

from platforms.factor_hub.domain.mining_contracts import canonical_hash, ValidationProtocol
from platforms.trading_hub.domain.backtest import replay


VALIDATOR_VERSION = "f1-independent-validator-v1"


def _finite(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and abs(value) <= 1e100 and math.isfinite(value)


def paired(values: list, labels: list, indices: list[int]) -> tuple[list, list, list[int]]:
    if (any(type(index) is not int or index < 0 or index >= len(values) or index >= len(labels) for index in indices)
            or len(set(indices)) != len(indices)):
        raise ValueError("sample indices must be unique and inside the authorized data slice")
    retained = [index for index in indices if index < len(values) and index < len(labels)
                and _finite(values[index]) and _finite(labels[index])]
    return [values[index] for index in retained], [labels[index] for index in retained], retained


def _pearson(x: list[float], y: list[float]) -> tuple[float | None, str]:
    if len(x) < 4:
        return None, "INSUFFICIENT_PAIRS"
    scale_x, scale_y = max(abs(value) for value in x), max(abs(value) for value in y)
    if not scale_x or not scale_y:
        return None, "CONSTANT_SERIES"
    x, y = [value/scale_x for value in x], [value/scale_y for value in y]
    mx, my = math.fsum(x)/len(x), math.fsum(y)/len(y)
    dx, dy = [value-mx for value in x], [value-my for value in y]
    vx, vy = math.fsum(value*value for value in dx), math.fsum(value*value for value in dy)
    if vx <= 1e-24 or vy <= 1e-24:
        return None, "CONSTANT_SERIES"
    rho = math.fsum(a*b for a,b in zip(dx,dy)) / math.sqrt(vx*vy)
    return max(-1.0, min(1.0, rho)), "COMPUTABLE"


def _ranks(values: list[float]) -> list[float]:
    ordered = sorted(range(len(values)), key=lambda index: values[index])
    ranks = [0.0]*len(values)
    start = 0
    while start < len(ordered):
        end = start+1
        while end < len(ordered) and values[ordered[end]] == values[ordered[start]]:
            end += 1
        rank = (start+1+end)/2
        for position in range(start,end):
            ranks[ordered[position]] = rank
        start = end
    return ranks


def time_series_ic(values: list, labels: list, indices: list[int], *, minimum_pairs=4) -> dict:
    x, y, retained = paired(values, labels, indices)
    if len(retained) < minimum_pairs:
        pearson, status, spearman = None, "INSUFFICIENT_PAIRS", None
    else:
        pearson, status = _pearson(x, y)
        spearman = _pearson(_ranks(x), _ranks(y))[0] if pearson is not None else None
    return {"metric_scope": "SINGLE_INSTRUMENT_TIME_SERIES", "status": status,
            "time_series_pearson_ic": pearson, "time_series_spearman_ic": spearman,
            "paired_samples": len(retained), "indices": retained, "mask_hash": canonical_hash(retained)}


def fit_mapping(values: list, training_indices: list[int], labels: list, *, maximum_exposure: float) -> dict:
    x, y, retained = paired(values, labels, training_indices)
    rho, status = _pearson(x,y)
    if rho is None:
        return {"status": status, "training_samples": len(retained)}
    mean = math.fsum(x)/len(x)
    scale = max(abs(value-mean) for value in x)
    deviation = scale * math.sqrt(math.fsum(((value-mean)/scale)**2 for value in x)/len(x)) if scale else 0
    if not math.isfinite(deviation) or deviation <= 1e-100:
        return {"status": "CONSTANT_SERIES", "training_samples": len(retained)}
    return {"status": "FROZEN", "version": "train-zscore-tanh-v1", "mean": mean, "deviation": deviation,
            "direction": 1 if rho >= 0 else -1, "maximum_exposure": maximum_exposure,
            "allow_short": False, "training_samples": len(retained), "training_mask_hash": canonical_hash(retained)}


def apply_mapping(values: list, mapping: dict) -> list[float | None]:
    if mapping.get("status") != "FROZEN" or mapping.get("version") != "train-zscore-tanh-v1":
        raise ValueError("mapping is not a frozen supported training fit")
    return [round(max(0.0, math.tanh(mapping["direction"]*(value-mapping["mean"])/mapping["deviation"])) * mapping["maximum_exposure"], 12)
            if _finite(value) else None for value in values]


def compare_duplicate(values: list, reference: list, indices: list[int], *, threshold: float, minimum_pairs: int) -> dict:
    comparison = time_series_ic(values, reference, indices, minimum_pairs=minimum_pairs)
    rho = comparison["time_series_pearson_ic"]
    return {**comparison, "comparison_segment": "validation", "absolute_threshold": threshold,
            "duplicate": rho is not None and abs(rho) >= threshold}


def selection_evaluation(values: list, split: dict, protocol: ValidationProtocol, *, bars: tuple[dict,...],
                         execution, expected_opens: list[str]) -> dict:
    """This function accepts only train/selection rows, never final holdout labels."""
    if set(split) - {"train", "validation"}:
        raise ValueError("search selection must not receive holdout labels")
    end = split["validation"].get("end_exclusive")
    if len(values) != len(bars) or (end is not None and any(datetime_from(bar["open_time"]) >= datetime_from(end) for bar in bars)):
        raise ValueError("selection data capability must end before the final holdout")
    if end is not None and any(datetime_from(value) >= datetime_from(end) for value in expected_opens):
        raise ValueError("selection calendar capability includes the final holdout")
    labels = [None]*len(values)
    for segment in split.values():
        for sample in segment["samples"]:
            if type(sample["index"]) is not int or not 0 <= sample["index"] < len(values):
                raise ValueError("selection input contains a sample outside its data capability")
            labels[sample["index"]] = sample["label"]
    training = [row["index"] for row in split["train"]["samples"]]
    validation = [row["index"] for row in split["validation"]["samples"]]
    mapping = fit_mapping(values, training, labels, maximum_exposure=protocol.maximum_exposure)
    training_ic = time_series_ic(values, labels, training, minimum_pairs=split["train"]["minimum_samples"])
    validation_ic = time_series_ic(values, labels, validation, minimum_pairs=split["validation"]["minimum_samples"])
    reasons = []
    if mapping["status"] != "FROZEN":
        reasons.append(mapping["status"])
    if validation_ic["status"] != "COMPUTABLE":
        reasons.append(validation_ic["status"])
    elif abs(validation_ic["time_series_pearson_ic"]) < protocol.minimum_abs_validation_ic:
        reasons.append("VALIDATION_IC_BELOW_THRESHOLD")
    if training_ic["status"] != "COMPUTABLE":
        reasons.append(training_ic["status"])
    # Direction is fixed from training, so reversed validation must not be rescued.
    if (mapping.get("status") == "FROZEN" and validation_ic["status"] == "COMPUTABLE"
            and mapping["direction"] * validation_ic["time_series_pearson_ic"] < protocol.minimum_abs_validation_ic):
        reasons.append("VALIDATION_DIRECTION_FAILED")
    folds = []
    midpoint = len(validation)//2
    for fold in (validation[:midpoint], validation[midpoint:]):
        folds.append(time_series_ic(values, labels, fold, minimum_pairs=4))
    positive = sum(fold["status"] == "COMPUTABLE" and mapping.get("direction",0) * fold["time_series_pearson_ic"] > 0 for fold in folds)
    if positive < protocol.minimum_positive_validation_folds:
        reasons.append("VALIDATION_FOLD_STABILITY_FAILED")
    validation_cost = None
    if mapping.get("status") == "FROZEN":
        try:
            validation_cost = _segment_replay(bars, apply_mapping(values, mapping), split["validation"], expected_opens, execution)
            reasons.extend(_cost_reasons(validation_cost, protocol, "VALIDATION"))
        except ValueError as exc:
            validation_cost = {"state": "UNAVAILABLE", "reason": str(exc)}
            reasons.append("VALIDATION_COST_UNAVAILABLE")
    return {"validator_version": VALIDATOR_VERSION, "stage": "SELECTION_ONLY",
            "passed_selection": not reasons, "reasons": sorted(set(reasons)), "mapping": mapping,
            "train": training_ic, "validation": validation_ic, "validation_folds": folds,
            "protocol_hash": canonical_hash(protocol.model_dump(mode="json")),
            "selection_calendar_hash": canonical_hash(expected_opens),
            "selection_bars_hash": canonical_hash(list(bars)), "selection_values_hash": canonical_hash(values),
            "execution_hash": canonical_hash(execution.model_dump(mode="json")), "validation_cost": validation_cost}


def independent_validation(*, values: list, bars: tuple[dict,...], split: dict, frozen: dict,
                           protocol: ValidationProtocol, execution, snapshot_hash: str,
                           preflight_ready: bool, trial_count: int, expected_opens: list[str],
                           expected_frozen_hash: str) -> dict:
    """Validate a frozen choice. This stage cannot re-fit or choose a direction."""
    frozen_hash = canonical_hash(frozen)
    if len(values) != len(bars) or type(trial_count) is not int or trial_count < 1:
        raise ValueError("validation requires aligned values/bars and a complete positive trial count")
    if frozen_hash != expected_frozen_hash:
        raise ValueError("selection freeze hash mismatch")
    if frozen.get("protocol_hash") != canonical_hash(protocol.model_dump(mode="json")):
        raise ValueError("validation protocol changed after candidate freeze")
    if frozen.get("execution_hash") != canonical_hash(execution.model_dump(mode="json")):
        raise ValueError("execution model changed after candidate freeze")
    selection_end = split["validation"].get("end_exclusive")
    prefix = [value for value in expected_opens if selection_end is None or datetime_from(value) < datetime_from(selection_end)]
    if frozen.get("selection_calendar_hash") != canonical_hash(prefix):
        raise ValueError("selection calendar changed after candidate freeze")
    prefix_bars = [bar for bar in bars if selection_end is None or datetime_from(bar["open_time"]) < datetime_from(selection_end)]
    if (frozen.get("selection_bars_hash") != canonical_hash(prefix_bars)
            or frozen.get("selection_values_hash") != canonical_hash(values[:len(prefix_bars)])):
        raise ValueError("selection input changed after candidate freeze")
    mapping = frozen["mapping"]
    reasons = []
    if not preflight_ready:
        reasons.append("INPUT_PREFLIGHT_FAILED")
    if not frozen.get("passed_selection") or mapping.get("status") != "FROZEN":
        reasons.append("SELECTION_NOT_PASSED")
    if reasons:
        return {"validator_version": VALIDATOR_VERSION, "passed": False, "reasons": reasons,
            "snapshot_hash": snapshot_hash, "frozen_selection_hash": frozen_hash,
            "trial_count": trial_count, "holdout": {"status": "NOT_ACCESSED"}, "mapping": mapping,
            "protocol": protocol.model_dump(mode="json"), "costs": {}}
    labels = [None]*len(values)
    for sample in split["holdout"]["samples"]:
        if type(sample["index"]) is not int or not 0 <= sample["index"] < len(values):
            raise ValueError("holdout sample is outside the authorized validator slice")
        labels[sample["index"]] = sample["label"]
    indices = [sample["index"] for sample in split["holdout"]["samples"]]
    holdout = time_series_ic(values, labels, indices, minimum_pairs=split["holdout"]["minimum_samples"])
    if holdout["status"] != "COMPUTABLE":
        reasons.append(holdout["status"])
    elif mapping.get("direction",0) * holdout["time_series_pearson_ic"] < protocol.minimum_holdout_ic:
        reasons.append("HOLDOUT_DIRECTION_FAILED")
    costs = {}
    if mapping.get("status") == "FROZEN":
        targets = apply_mapping(values, mapping)
        for name in ("validation", "holdout"):
            segment = split[name]
            try:
                replayed = _segment_replay(bars, targets, segment, expected_opens, execution)
                costs[name] = replayed
                reasons.extend(_cost_reasons(replayed, protocol, name.upper()))
            except ValueError as exc:
                costs[name] = {"state": "UNAVAILABLE", "reason": str(exc)}
                reasons.append(name.upper()+"_COST_UNAVAILABLE")
    return {"validator_version": VALIDATOR_VERSION, "passed": not reasons, "reasons": sorted(set(reasons)),
            "snapshot_hash": snapshot_hash, "frozen_selection_hash": frozen_hash, "protocol": protocol.model_dump(mode="json"),
            "trial_count": trial_count, "metric_scope": "SINGLE_INSTRUMENT_TIME_SERIES", "holdout": holdout,
            "calendar_hash": canonical_hash(expected_opens), "mapping": mapping, "costs": costs}


def datetime_from(value):
    from datetime import datetime
    return datetime.fromisoformat(str(value))


def _segment_replay(bars, targets, segment, expected_opens, execution):
    start = datetime_from(segment["start"])
    end = datetime_from(segment["end_exclusive"]) if segment.get("end_exclusive") else None
    selected = [i for i,bar in enumerate(bars) if datetime_from(bar["open_time"]) >= start and (end is None or datetime_from(bar["open_time"]) < end)]
    if len(selected) < 2:
        raise ValueError("COST_SAMPLES_INSUFFICIENT")
    rows = tuple(bars[i] for i in selected)
    expected = [value for value in expected_opens if datetime_from(value) >= start and (end is None or datetime_from(value) < end)]
    return replay(rows, [targets[i] for i in selected], config=execution, expected_opens=expected)


def _cost_reasons(replayed, protocol, segment):
    reasons = []
    metrics = replayed["metrics"]
    if metrics["total_return"] is None or metrics["total_return"] < protocol.minimum_net_return:
        reasons.append(segment+"_NET_RETURN_BELOW_THRESHOLD")
    if metrics["turnover"] > protocol.maximum_turnover:
        reasons.append(segment+"_TURNOVER_ABOVE_THRESHOLD")
    if metrics["trade_count"] < protocol.minimum_cost_trades:
        reasons.append(segment+"_COST_TRADES_INSUFFICIENT")
    return reasons
