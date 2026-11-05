"""Causal F1 input preflight and purged forward partitions."""
from dataclasses import asdict, dataclass
from datetime import datetime
import hashlib
import json
import math


@dataclass(frozen=True)
class InputProtocol:
    warmup: int = 20
    horizon: int = 1
    gap: int = 0
    train_fraction: float = 0.6
    validation_fraction: float = 0.2
    minimum_train: int = 120
    minimum_validation: int = 40
    minimum_holdout: int = 40
    minimum_coverage: float = 0.9
    version: str = "f1-input-v1"

    def __post_init__(self):
        if not (1 <= self.warmup <= 5000 and 1 <= self.horizon <= 1000 and 0 <= self.gap <= 1000):
            raise ValueError("invalid warmup, label horizon or gap")
        if not (0 < self.train_fraction < 1 and 0 < self.validation_fraction < 1
                and self.train_fraction + self.validation_fraction < 1):
            raise ValueError("forward partition fractions must leave a final holdout")
        if min(self.minimum_train, self.minimum_validation, self.minimum_holdout) < 4:
            raise ValueError("each partition needs at least four samples")
        if not 0 < self.minimum_coverage <= 1 or self.version != "f1-input-v1":
            raise ValueError("unknown protocol or invalid coverage threshold")


def preflight(bars: list[dict], expected_opens: list[str], protocol: InputProtocol) -> dict:
    config = asdict(protocol)
    result = {"protocol": config, "protocol_hash": hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest(),
              "bar_count": len(bars), "formal_ready": False, "reasons": [], "segments": {}, "excluded": []}
    if not expected_opens:
        result["reasons"].append("VERIFIED_CALENDAR_REQUIRED")
        return result
    calendar = [datetime.fromisoformat(value) for value in expected_opens]
    opens = [datetime.fromisoformat(str(bar["open_time"])) for bar in bars]
    if any(value.tzinfo is None for value in calendar + opens):
        raise ValueError("preflight timestamps must include timezone")
    if any(a >= b for a, b in zip(calendar, calendar[1:])) or any(a >= b for a, b in zip(opens, opens[1:])):
        raise ValueError("calendar and bars must be strictly ordered without duplicates")
    lookup = {value: i for i, value in enumerate(opens)}
    calendar_index = {value: i for i, value in enumerate(calendar)}
    if any(value not in calendar_index for value in opens):
        result["reasons"].append("BARS_OUTSIDE_CALENDAR")
        return result
    n = len(calendar)
    train_end = int(n * protocol.train_fraction)
    validation_end = int(n * (protocol.train_fraction + protocol.validation_fraction))
    bounds = {"train": (0, train_end), "validation": (train_end + protocol.gap, validation_end),
              "holdout": (validation_end + protocol.gap, n)}
    for name, (start, end) in bounds.items():
        samples = []
        eligible = 0
        for position in range(start, end):
            if position < protocol.warmup - 1:
                result["excluded"].append({"calendar_index": position, "segment": name, "reason": "WARMUP"})
                continue
            eligible += 1
            signal_at = calendar[position]
            entry_position, exit_position = position + 1, position + protocol.horizon + 1
            reason = None
            if exit_position >= end:
                reason = "LABEL_CROSSES_PARTITION" if end < n else "LABEL_EXIT_UNAVAILABLE"
            needed = calendar[max(0, position - protocol.warmup + 1):min(exit_position + 1, n)]
            if reason is None and any(value not in lookup for value in needed):
                reason = "MISSING_TRADING_BAR"
            if reason:
                result["excluded"].append({"calendar_index": position, "segment": name, "reason": reason})
                continue
            index, entry, exit_ = lookup[signal_at], lookup[calendar[entry_position]], lookup[calendar[exit_position]]
            signal, entry_bar, exit_bar = bars[index], bars[entry], bars[exit_]
            prices = [float(entry_bar["open"]), float(exit_bar["open"])]
            if (not all(math.isfinite(price) and price > 0 for price in prices)
                    or not all(bars[lookup[value]].get("is_closed") and bars[lookup[value]].get("quality_status") == "AVAILABLE"
                               for value in needed)):
                result["excluded"].append({"calendar_index": position, "segment": name, "reason": "INVALID_LABEL_INPUT"})
                continue
            if datetime.fromisoformat(str(signal["close_time"])) > calendar[entry_position]:
                raise ValueError("label entry precedes signal availability")
            samples.append({"index": index, "calendar_index": position, "signal_at": signal["close_time"],
                            "entry_at": entry_bar["open_time"], "exit_at": exit_bar["open_time"],
                            "label": prices[1] / prices[0] - 1})
        coverage = len(samples) / max(eligible, 1)
        minimum = getattr(protocol, "minimum_" + name)
        result["segments"][name] = {"start": calendar[start].isoformat() if start < n else None,
            "end_exclusive": calendar[end].isoformat() if end < n else None,
            "effective_samples": len(samples), "coverage": coverage, "minimum_samples": minimum, "samples": samples}
        if len(samples) < minimum:
            result["reasons"].append(name.upper() + "_INSUFFICIENT_SAMPLES")
        if coverage < protocol.minimum_coverage:
            result["reasons"].append(name.upper() + "_INSUFFICIENT_COVERAGE")
    result["formal_ready"] = not result["reasons"]
    result["calendar_hash"] = hashlib.sha256(json.dumps(expected_opens).encode()).hexdigest()
    return result
