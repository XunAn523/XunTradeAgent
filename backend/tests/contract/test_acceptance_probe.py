"""Offline contract only. No server, runtime registry or deployed reports."""
from datetime import datetime, timedelta
import json
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid4

import pytest

from scripts import acceptance_probe as probe


DATABASE = "xuntradeagent_test_probe_offline"
URL = f"postgresql://reader:NEVER_ECHO@127.0.0.1:55777/{DATABASE}"
RUN = uuid4()


@pytest.fixture
def offline(monkeypatch):
    connection = MagicMock()
    connection.fetchval = AsyncMock(return_value=True)
    connection.close = AsyncMock()
    connect = AsyncMock(return_value=connection)
    guard = Mock()
    monkeypatch.setattr(probe.asyncpg, "connect", connect)
    monkeypatch.setattr(probe, "deny_validation_endpoint", guard)
    monkeypatch.setenv(probe.DATABASE_ENV, URL)
    monkeypatch.setenv("DATABASE_URL", "postgresql://daily.invalid/daily")
    monkeypatch.setenv("XUNTRADE_TEST_DATABASE_URL", "postgresql://other.invalid/test")
    return connect, connection, guard


def invoke(output, flow="A"):
    return probe.main(["--flow", flow, "--run-id", str(RUN), "--output", str(output)])


@pytest.mark.parametrize("flow,table,host", [
    ("A", "workflow.runs", "127.0.0.1"),
    ("PA", "pa.runs", "[::1]"),
    ("PA", "pa.runs", "localhost"),
])
def test_probe_is_read_only_scoped_bounded_and_redacted(offline, tmp_path, monkeypatch, capsys, flow, table, host):
    connect, conn, guard = offline
    monkeypatch.setenv(probe.DATABASE_ENV, URL.replace("127.0.0.1", host))
    output = tmp_path / "result.json"
    assert invoke(output, flow) == 0
    options = connect.await_args.kwargs
    assert not connect.await_args.args and "dsn" not in options
    assert options["host"] == ("::1" if host == "[::1]" else "127.0.0.1")
    assert options["port"] == 55777 and options["database"] == DATABASE
    assert options["timeout"] <= 2 and options["command_timeout"] <= 2
    assert options["server_settings"]["default_transaction_read_only"] == "on"
    guard.assert_called_once_with(URL.replace("reader:NEVER_ECHO@", "").replace("127.0.0.1", host if host != "localhost" else "127.0.0.1"))
    conn.transaction.assert_called_once_with(readonly=True)
    conn.fetchval.assert_awaited_once()
    sql, database, run_id, tenant = conn.fetchval.await_args.args
    assert sql.startswith("select ") and f"from {table} " in sql and ";" not in sql
    assert str(RUN) not in sql and (database, run_id, tenant) == (DATABASE, RUN, probe.LOCAL_TENANT_ID)
    conn.close.assert_awaited_once_with(timeout=1)
    raw = output.read_text(encoding="utf-8")
    data = json.loads(raw)
    assert datetime.fromisoformat(data.pop("checked_at")).utcoffset() == timedelta(0)
    assert data == dict(flow=flow, run_id=str(RUN), scope="SYNTHETIC_PAPER_ONLY", state="REACHABLE")
    assert "NEVER_ECHO" not in raw and capsys.readouterr() == ("", "")


@pytest.mark.parametrize("url", [
    None, URL.replace("127.0.0.1", "outside.invalid"), URL.replace(":55777", ""),
    URL.replace(DATABASE, "xuntradeagent"), URL.replace(DATABASE, "xuntradeagent_test_" + "a" * 32),
    URL.replace(DATABASE, "xuntradeagent_test_probe_"), URL.replace(DATABASE, DATABASE + "/other"),
    URL.replace(DATABASE, DATABASE + "%2fother"), URL.replace("postgresql:", "http:"),
    URL.replace("reader:NEVER_ECHO@", ""), URL + "?host=outside.invalid", URL + "?database=daily",
    URL + "#fragment", URL.replace(":55777", ":99999"),
])
def test_no_runtime_or_fallback_targets(offline, tmp_path, monkeypatch, capsys, url):
    connect, _, _ = offline
    if url is None:
        monkeypatch.delenv(probe.DATABASE_ENV)
    else:
        monkeypatch.setenv(probe.DATABASE_ENV, url)
    output = tmp_path / "rejected.json"
    assert invoke(output) == 2
    connect.assert_not_called()
    assert not output.exists() and "NEVER_ECHO" not in capsys.readouterr().err


def test_runtime_registry_veto_precedes_connection(offline, tmp_path, capsys):
    connect, _, guard = offline
    guard.side_effect = ValueError("RUNTIME_ENDPOINT_IS_NOT_A_TEST_TARGET NEVER_ECHO")
    output = tmp_path / "blocked"
    assert invoke(output) == 2
    connect.assert_not_called()
    assert not output.exists() and "NEVER_ECHO" not in capsys.readouterr().err


@pytest.mark.parametrize("failure", ["missing", "connection", "timeout", "permission"])
def test_missing_or_unreachable_never_discloses_diagnostics(offline, tmp_path, capsys, failure):
    connect, conn, _ = offline
    if failure == "connection":
        connect.side_effect = OSError("NEVER_ECHO")
    elif failure == "missing":
        conn.fetchval.return_value = False
    elif failure == "timeout":
        conn.fetchval.side_effect = TimeoutError("NEVER_ECHO")
    else:
        conn.fetchval.side_effect = probe.asyncpg.InsufficientPrivilegeError("NEVER_ECHO")
    output = tmp_path / "failure.json"
    assert invoke(output) == 1
    if failure != "connection":
        conn.close.assert_awaited_once()
    raw = output.read_text(encoding="utf-8")
    assert json.loads(raw)["state"] == "UNREACHABLE"
    assert "NEVER_ECHO" not in raw and capsys.readouterr() == ("", "")


def test_output_is_exclusive_even_after_preflight(offline, tmp_path):
    connect, conn, _ = offline
    output = tmp_path / "reserved"
    output.write_text("original", encoding="utf-8")
    assert invoke(output) == 2
    connect.assert_not_called()
    assert output.read_text(encoding="utf-8") == "original"
    raced = tmp_path / "raced"
    conn.fetchval.side_effect = lambda *_: raced.write_text("other", encoding="utf-8")
    assert invoke(raced) == 2
    assert raced.read_text(encoding="utf-8") == "other"


@pytest.mark.parametrize("directory", ["a-loop-1", "B-LOOP-1"])
def test_staging_rejects_existing_observer_slot_names(offline, tmp_path, directory):
    target = tmp_path / directory
    target.mkdir()
    assert invoke(target / "probe.json") == 2
    offline[0].assert_not_called()
    assert not list(target.iterdir())
