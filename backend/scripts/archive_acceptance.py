"""Archive local acceptance-page exports. Never inspect, restart or drive an observer."""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path, PureWindowsPath
import re
import stat
from uuid import UUID


MAX_BYTES = 1 << 20
GRACE = timedelta(minutes=16)
STATES = {"WAIT", "PASS", "FAIL", "ERROR", "STOPPED"}
OBSERVERS = {"RUNNING", "OFFLINE", "UNKNOWN", "OVERDUE", "FINISHED"}
COUNTERS = ("observed", "orders", "fills")
FINAL_GATES = {
    "A": {"a_finance", "a_model_proposals", "a_authority", "a_actual_dates",
          "a_session_projection", "a_runtime_feedback", "a_loop_outcome"},
    "PA": {"pa_finance", "pa_feedback", "pa_model_stages", "pa_actual_roundtrip"},
}


def _require(ok):
    if not ok:
        raise ValueError("Invalid acceptance evidence")


def _local(path):
    path = Path(path)
    _require(not PureWindowsPath(path).drive.startswith("\\\\"))
    path = Path.cwd() / path
    current = Path(path.anchor)
    for part in path.parts[1:]:
        _require(part.casefold() not in {"a-loop-1", "b-loop-1", "paper-status.json", ".."}
                 and not part.endswith((" ", ".")) and ":" not in part
                 and not PureWindowsPath(part).is_reserved())
        current /= part
        if current.exists() or current.is_symlink():
            info = current.lstat()
            _require(not stat.S_ISLNK(info.st_mode)
                     and not getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT)
    _require(current.resolve() == current)
    return current


def _unique(pairs):
    value = dict(pairs)
    _require(len(value) == len(pairs))
    return value


def _read(path):
    _require(path.suffix.lower() == ".json" and path.is_file() and path.stat().st_nlink == 1)
    with path.open("rb") as stream:
        raw = stream.read(MAX_BYTES + 1)
    _require(len(raw) <= MAX_BYTES)
    return json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_unique)


def _utc(value):
    instant = datetime.fromisoformat(value)
    _require(instant.utcoffset() is not None)
    return instant.astimezone(timezone.utc)


def _terminal(row):
    # Only accept an already complete exported verdict. Never turn counters into PASS.
    names = [g["name"] for g in row["gates"]]
    _require(len(names) == len(set(names)) and FINAL_GATES[row["flow"]] <= set(names)
             and all(g["state"] == "PASS" for g in row["gates"]))
    if row["flow"] == "PA":
        _require(row["pending"] == row["protections"] == 0 and row["reconciliations"] > 0
                 and re.fullmatch(r"0(?:\.0+)?", row["quantity"]))


def _summary(data, *, exported):
    _require(data["read_only"] is True and isinstance(data["flows"], list) and len(data["flows"]) == 2)
    checked = _utc(data["checked_at"])
    rows = []
    for row in data["flows"]:
        flow, state, observer = row["flow"], row["state"], row["observer"]
        _require(flow in FINAL_GATES and state in STATES and observer in OBSERVERS)
        uid = UUID(row["run_id"])
        _require(uid.int and type(row["new_model_calls"]) is int and row["new_model_calls"] == 0)
        seen, stop = _utc(row["checked_at"]), _utc(row["stop_before"])
        target = _utc(row["next_close"]) if row.get("next_close") is not None else None
        _require(seen <= checked + timedelta(minutes=1) and (target is None or target < stop))
        counts = {key: row.get(key) for key in COUNTERS}
        for count in counts.values():
            _require(count is None or type(count) is int and 0 <= count < 2**53)
        if state == "WAIT":
            _require(all(v is not None for v in counts.values()))
        if state == "PASS":
            _require(observer == "FINISHED" and target is None)
            if exported:
                _terminal(row)
            if flow == "A":
                _require(counts["observed"] == 3)
            else:
                _require(all(v is not None and v >= 2 for v in counts.values()))
        rows.append(dict(run_id=str(uid), flow=flow, state=state, observer=observer, new_model_calls=0,
                         checked_at=seen.isoformat(), stop_before=stop.isoformat(),
                         next_close=target.isoformat() if target else None, **counts))
    _require({item["flow"] for item in rows} == set(FINAL_GATES)
             and rows[0]["run_id"] != rows[1]["run_id"])
    return dict(read_only=True, checked_at=checked.isoformat(), flows=sorted(rows, key=lambda r: r["flow"]))


def _changes(before, after):
    changes = {}
    if before is None:
        return changes
    _require(_utc(after["checked_at"]) >= _utc(before["checked_at"]))
    for old, new in zip(before["flows"], after["flows"]):
        _require(all(old[k] == new[k] for k in ("flow", "run_id", "stop_before")))
        _require(_utc(new["checked_at"]) >= _utc(old["checked_at"]))
        _require(old["state"] != "PASS" or new["state"] == "PASS")
        for name in COUNTERS:
            if new[name] is not None and old[name] is not None:
                _require(new[name] >= old[name])
        if old["next_close"] and new["next_close"]:
            _require(_utc(new["next_close"]) >= _utc(old["next_close"]))
        fields = sorted(k for k in new if k != "checked_at" and old[k] != new[k])
        if fields:
            changes[new["flow"]] = fields
    return changes


def _encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def _record(sequence, previous, summary):
    record = dict(version=1, sequence=sequence, previous_sha256=previous, summary=summary)
    return record | {"sha256": hashlib.sha256(_encode(record)).hexdigest()}


def _history(directory):
    previous = last = digest = None
    count = 0
    if directory.exists():
        for count, path in enumerate(sorted(directory.iterdir()), start=1):
            _require(path.name == f"{count:08d}.json")
            record = _read(_local(path))
            summary = _summary(record["summary"], exported=False)
            _require(_encode(record) == _encode(_record(count, digest, summary)))
            changes = _changes(last, summary)
            _require(last is None or changes)
            previous, last, digest = last, summary, record["sha256"]
    return previous, last, digest, count


def _advice(summary, now):
    if all(item["state"] == "PASS" for item in summary["flows"]):
        return "FINISHED"
    if now > _utc(summary["checked_at"]) + GRACE:
        return "MANUAL_REVIEW"
    for item in summary["flows"]:
        if item["state"] == "PASS":
            continue
        deadline = _utc(item["next_close"] or item["checked_at"]) + GRACE
        if (item["state"] != "WAIT" or item["observer"] != "RUNNING"
                or now >= _utc(item["stop_before"]) or now > deadline):
            return "MANUAL_REVIEW"
    return "WAIT"


def inspect_export(command: str, archive_dir: Path, source: Path | None = None) -> dict:
    _require(command in {"archive", "compare", "preflight"})
    directory = _local(archive_dir)
    _require(directory != Path.cwd() and directory != directory.parent)
    previous, last, digest, count = _history(directory)
    now = datetime.now(timezone.utc)
    if source:
        path = _local(source)
        _require(not path.is_relative_to(directory))
        current = _summary(_read(path), exported=True)
        _require(_utc(current["checked_at"]) <= now + timedelta(minutes=1))
        changes = _changes(last, current)
    else:
        _require(command == "compare" and previous is not None)
        current, changes = last, _changes(previous, last)
    _require(command == "archive" or count > 0)
    added = command == "archive" and (last is None or bool(changes))
    if added:
        directory.mkdir(exist_ok=True)
        _require(_local(directory) == directory)
        count += 1
        record = _record(count, digest, current)
        with (directory / f"{count:08d}.json").open("xb") as stream:
            stream.write(_encode(record))
            stream.flush()
            os.fsync(stream.fileno())
    return dict(action=_advice(current, now), archived=added, snapshots=count, changes=changes)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("archive", "compare", "preflight"))
    parser.add_argument("--archive-dir", required=True, type=Path)
    parser.add_argument("--input", type=Path)
    args = parser.parse_args(argv)
    try:
        result = inspect_export(args.command, args.archive_dir, args.input)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, RuntimeError, OverflowError):
        print(json.dumps({"action": "MANUAL_REVIEW", "archived": False, "error": "INVALID_EXPORT_OR_HISTORY"}))
        return 1
    print(json.dumps(result))
    return 2 if result["action"] == "MANUAL_REVIEW" else 0


if __name__ == "__main__":
    raise SystemExit(main())
