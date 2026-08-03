from __future__ import annotations

from datetime import datetime, timezone

from scripts.sync_cn_equity_catalog import psql_command, psql_copy_payload, psql_sync_script
from platforms.data_hub.adapters.providers.eastmoney_public.listed_equities import ListedEquity


def test_psql_payload_keeps_canonical_instrument_and_provider_symbols() -> None:
    payload = psql_copy_payload(
        [ListedEquity("CN.SSE", "600519", "贵州茅台")],
        "eastmoney-cn-equity-20260803",
        datetime(2026, 8, 3, tzinfo=timezone.utc),
    )

    assert "EQUITY:CN.SSE:600519" in payload
    assert "1.600519" in payload
    assert "贵州茅台" in payload


def test_psql_command_keeps_the_password_out_of_process_arguments() -> None:
    command, environment = psql_command(
        "postgresql://user:secret@127.0.0.1:5432/catalog?sslmode=disable",
        "psql",
    )

    assert "secret" not in command
    assert environment["PGPASSWORD"] == "secret"
    assert environment["PGSSLMODE"] == "disable"


def test_psql_sync_script_uses_a_single_transaction_and_copy() -> None:
    payload = "EQUITY:CN.SSE:600519\n"
    script = psql_sync_script(payload)

    assert script.lstrip().startswith("begin;")
    assert "copy staged_cn_equity_catalog from stdin" in script
    assert "insert into symbol_mappings" in script
    assert "EQUITY:CN.SSE:600519\n\n\\." not in script
    assert script.rstrip().endswith("commit;")
