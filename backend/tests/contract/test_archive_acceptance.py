from datetime import datetime, timedelta, timezone
import json
from uuid import uuid4

import pytest

from scripts.archive_acceptance import FINAL_GATES, inspect_export, main


PRIVATE = "never-archive-raw-plans-or-holdings"


@pytest.fixture
def example(tmp_path):
    now = datetime.now(timezone.utc) - timedelta(minutes=2)
    rows = [
        dict(flow=flow, state="WAIT", run_id=str(uuid4()), observer="RUNNING", checked_at=now.isoformat(),
             stop_before=(now + timedelta(days=4)).isoformat(), next_close=(now + timedelta(days=1)).isoformat(),
             observed=0, fills=0, orders=int(flow == "PA"), new_model_calls=0, plan=PRIVATE, quantity=PRIVATE)
        for flow in ("A", "PA")
    ]
    return (tmp_path / "archive", tmp_path / "export.json",
            dict(checked_at=now.isoformat(), read_only=True, flows=rows, detail=PRIVATE))


def save(example):
    _, source, data = example
    source.write_text(json.dumps(data), encoding="utf-8")
    return source


def test_dedup_changes_and_read_only_preflight(example):
    directory, source, data = example
    assert inspect_export("archive", directory, save(example)) == {
        "archived": True, "snapshots": 1, "changes": {}, "action": "WAIT"}
    first = directory / "00000001.json"
    original = first.read_bytes()
    assert PRIVATE.encode() not in original
    assert b"quantity" not in original and b"plan" not in original
    data["checked_at"] = datetime.now(timezone.utc).isoformat()
    data["flows"].reverse()
    assert not inspect_export("archive", directory, save(example))["archived"]
    data["flows"][0].update(checked_at=data["checked_at"], fills=1, observed=1)
    before = source.read_bytes()
    assert inspect_export("preflight", directory, save(example))["changes"] == {"PA": ["fills", "observed"]}
    assert list(directory.iterdir()) == [first] and first.read_bytes() == original
    assert inspect_export("compare", directory, source)["snapshots"] == 1
    assert inspect_export("archive", directory, source)["snapshots"] == 2
    assert inspect_export("compare", directory)["changes"] == {"PA": ["fills", "observed"]}
    assert first.read_bytes() == original
    assert source.read_bytes() != before and json.loads(source.read_bytes()) == data
    assert not inspect_export("archive", directory, source)["archived"]


@pytest.mark.parametrize("change", [
    {"state": "ERROR"}, {"state": "STOPPED", "observer": "FINISHED"},
    {"observer": "OVERDUE"}, {"observer": "UNKNOWN"}, {"observer": "OFFLINE"},
])
def test_stopped_or_missing_observer_is_not_restart_authority(example, change):
    directory, _, data = example
    inspect_export("archive", directory, save(example))
    data["flows"][0].update(change)
    result = inspect_export("preflight", directory, save(example))
    assert result["action"] == "MANUAL_REVIEW" and not result["archived"]


def test_old_export_requires_review_even_with_a_future_close(example):
    directory, _, data = example
    stale = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
    data["checked_at"] = stale
    for row in data["flows"]:
        row["checked_at"] = stale
    assert inspect_export("archive", directory, save(example))["action"] == "MANUAL_REVIEW"


@pytest.mark.parametrize("mutation", [
    lambda d: d.update(read_only=False),
    lambda d: d.update(checked_at="2020-01-01T00:00:00Z"),
    lambda d: d["flows"][1].update(flow="A"),
    lambda d: d["flows"][0].update(run_id=str(uuid4())),
    lambda d: d["flows"][0].update(checked_at="2020-01-01T00:00:00Z"),
    lambda d: d["flows"][0].update(stop_before="2030-01-01T00:00:00Z"),
    lambda d: d["flows"][1].update(next_close="2020-01-01T00:00:00Z"),
    lambda d: d["flows"][0].update(new_model_calls=1),
    lambda d: d["flows"][1].update(orders=0),
    lambda d: d["flows"][1].update(orders=[{"detail": PRIVATE}]),
    lambda d: d["flows"][1].update(observer=PRIVATE),
    lambda d: d["flows"][0].update(fills=True),
    lambda d: d["flows"][1].update(run_id=d["flows"][0]["run_id"]),
])
def test_no_overwrite_or_identity_regression(example, mutation, capsys):
    directory, source, data = example
    inspect_export("archive", directory, save(example))
    old = {f.name: f.read_bytes() for f in directory.iterdir()}
    mutation(data)
    save(example)
    assert main(["archive", "--input", str(source), "--archive-dir", str(directory)]) == 1
    message = capsys.readouterr().out
    assert PRIVATE not in message and json.loads(message)["action"] == "MANUAL_REVIEW"
    assert old == {f.name: f.read_bytes() for f in directory.iterdir()}


def test_only_exported_complete_verdict_is_finished(example):
    directory, _, data = example
    for row in data["flows"]:
        row.update(observed=3, orders=2, fills=2, pending=0, protections=0, reconciliations=1, quantity="0.00")
    assert inspect_export("archive", directory, save(example))["action"] == "WAIT"
    for row in data["flows"]:
        row.update(state="PASS", observer="FINISHED", next_close=None, gates=[])
    with pytest.raises(ValueError):
        inspect_export("preflight", directory, save(example))
    for row in data["flows"]:
        row["gates"] = [{"name": name, "state": "PASS", "evidence": PRIVATE} for name in FINAL_GATES[row["flow"]]]
    assert inspect_export("archive", directory, save(example))["action"] == "FINISHED"
    assert all(PRIVATE.encode() not in p.read_bytes() for p in directory.iterdir())


def test_corruption_or_unrelated_directory_blocks_publication(example):
    directory, source, _ = example
    inspect_export("archive", directory, save(example))
    first = directory / "00000001.json"
    original = first.read_bytes()
    first.write_bytes(original.replace(b"RUNNING", b"OFFLINE"))
    with pytest.raises(ValueError):
        inspect_export("preflight", directory, source)
    first.write_bytes(original)
    unrelated = directory / "notes.txt"
    unrelated.write_text("keep", encoding="utf-8")
    with pytest.raises(ValueError):
        inspect_export("archive", directory, source)
    assert unrelated.read_text(encoding="utf-8") == "keep" and first.read_bytes() == original


def test_explicit_local_export_and_checkpoint_required(example):
    directory, source, _ = example
    save(example)
    with pytest.raises(ValueError):
        inspect_export("preflight", directory, source)
    with pytest.raises(ValueError):
        inspect_export("archive", directory)
    for invalid in (source.parent / "a-loop-1" / "saved.json", source.parent / "paper-status.json",
                    source.parent / "child" / ".." / "export.json"):
        with pytest.raises(ValueError):
            inspect_export("archive", directory, invalid)
    assert not directory.exists()
