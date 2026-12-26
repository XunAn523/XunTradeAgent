"""One-shot reachability evidence for a new, dedicated local Paper test database.

Set XUNTRADE_ACCEPTANCE_PROBE_DATABASE_URL to an explicit PostgreSQL URL with
user, password, loopback host, port and database xuntradeagent_test_probe_<name>.
Run python -m scripts.acceptance_probe --flow A --run-id UUID --output NEW_FILE.
The operator decides whether to publish the resulting snapshot. A missing run
and an unavailable database both produce UNREACHABLE, never a workflow verdict.
"""
import argparse
import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sys
from urllib.parse import unquote, urlsplit
from uuid import UUID

import asyncpg

from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from scripts.runtime_isolation import deny_validation_endpoint


DATABASE_ENV = "XUNTRADE_ACCEPTANCE_PROBE_DATABASE_URL"
QUERIES = {
    "A": """select current_database()::text = $1 and exists(
        select 1 from workflow.runs where run_id=$2::uuid and tenant_id=$3::uuid)""",
    "PA": """select current_database()::text = $1 and exists(
        select 1 from pa.runs where run_id=$2::uuid and tenant_id=$3::uuid)""",
}


def _connection_options():
    # Never forward an untrusted DSN to the driver. In particular, query
    # parameters must not override a validated endpoint, database or role.
    raw = os.environ.get(DATABASE_ENV, "")
    url = urlsplit(raw)
    host = "127.0.0.1" if url.hostname == "localhost" else url.hostname
    if (url.scheme not in {"postgres", "postgresql"} or host not in {"127.0.0.1", "::1"}
            or not url.port or not url.username or not url.password or "?" in raw or "#" in raw
            or not re.fullmatch(r"/xuntradeagent_test_probe_[a-z0-9][a-z0-9_]*", url.path)
            or len(url.path) > 64):
        raise ValueError("Dedicated probe database required")
    endpoint = "[::1]" if host == "::1" else host
    deny_validation_endpoint(f"postgresql://{endpoint}:{url.port}{url.path}")
    return dict(host=host, port=url.port, database=url.path[1:],
                user=unquote(url.username, errors="strict"), password=unquote(url.password, errors="strict"))


async def _reachable(options, flow, run_id):
    try:
        async with asyncio.timeout(5):
            connection = await asyncpg.connect(
                **options, timeout=2, command_timeout=2,
                server_settings={"default_transaction_read_only": "on",
                                 "statement_timeout": "1500", "lock_timeout": "500"})
            try:
                async with connection.transaction(readonly=True):
                    found = await connection.fetchval(
                        QUERIES[flow], options["database"], run_id, LOCAL_TENANT_ID)
            finally:
                await connection.close(timeout=1)
            return found is True
    except (OSError, TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError):
        return False


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--flow", choices=tuple(QUERIES), required=True)
    parser.add_argument("--run-id", type=UUID, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        options = _connection_options()
        output = args.output
        # The current observation directories must never be used as staging areas.
        for path in (output.absolute(), output.parent.resolve(strict=True)):
            if any(part.casefold() in {"a-loop-1", "b-loop-1"} for part in path.parts):
                raise ValueError("Reserved observer directory")
        if output.exists() or output.is_symlink():
            raise FileExistsError
        reachable = asyncio.run(_reachable(options, args.flow, args.run_id))
        report = dict(flow=args.flow, run_id=str(args.run_id),
                      checked_at=datetime.now(timezone.utc).isoformat(),
                      scope="SYNTHETIC_PAPER_ONLY", state="REACHABLE" if reachable else "UNREACHABLE")
        # Exclusive creation also rejects a file inserted after the preflight.
        with output.open("x", encoding="utf-8") as target:
            target.write(json.dumps(report) + "\n")
        return 0 if reachable else 1
    except Exception:
        # Do not surface configuration, filesystem paths or driver diagnostics.
        print("Probe configuration or output unavailable.", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
