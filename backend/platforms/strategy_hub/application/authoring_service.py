"""Persistent and in-memory services for user-authored Python strategy programs."""

from __future__ import annotations

import asyncio
import hashlib
import json
from datetime import datetime, timezone
from typing import Any

from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7
from platforms.strategy_hub.domain.python_dsl import COMPILER_VERSION, validate_python_strategy
from platforms.strategy_hub.domain.factor_references import factor_references


_LOCAL_PRINCIPAL_ID = "00000000-0000-0000-0000-000000000002"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _revision_hash(strategy_id,revision,validation_hash,references):
    binding=hashlib.sha256(json.dumps(references,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()
    return hashlib.sha256(f"{strategy_id}:{revision}:{validation_hash}:{binding}".encode()).hexdigest()


def _json_object(value: Any) -> dict[str, Any] | None:
    if value is None:
        return None
    decoded = json.loads(value) if isinstance(value, str) else value
    return dict(decoded) if isinstance(decoded, dict) else None


def _json_list(value: Any) -> list[dict[str, Any]]:
    if value is None:
        return []
    decoded = json.loads(value) if isinstance(value, str) else value
    return list(decoded) if isinstance(decoded, list) else []


class MemoryUserStrategyAuthoringService:
    """Development fallback with the same public contract as PostgreSQL."""

    def __init__(self) -> None:
        self._strategies: dict[str, dict[str, Any]] = {}
        self._guard = asyncio.Lock()

    async def create(self, name: str) -> dict[str, Any]:
        clean_name = name.strip()
        if not clean_name:
            raise ValueError("strategy name is required")
        async with self._guard:
            if any(item["name"].casefold() == clean_name.casefold() for item in self._strategies.values()):
                raise ValueError("strategy name already exists")
            strategy_id = new_uuid7()
            now = _now()
            value = {
                "strategy_id": strategy_id,
                "name": clean_name,
                "state": "DRAFT",
                "current_revision": None,
                "created_at": now,
                "updated_at": now,
                "draft": self._empty_draft(strategy_id),
                "revisions": [],
                "bindings": [],
            }
            self._strategies[strategy_id] = value
            return self._public(value)

    async def list(self) -> list[dict[str, Any]]:
        async with self._guard:
            return [self._summary(item) for item in sorted(self._strategies.values(), key=lambda item: item["updated_at"], reverse=True)]

    async def get(self, strategy_id: str) -> dict[str, Any] | None:
        async with self._guard:
            value = self._strategies.get(strategy_id)
            return self._public(value) if value else None

    async def save_draft(self, strategy_id: str, source_text: str) -> dict[str, Any]:
        async with self._guard:
            strategy = self._require(strategy_id)
            draft = strategy["draft"]
            draft.update({
                "source_text": source_text,
                "canonical_definition": None,
                "validation_state": "DRAFT",
                "validation_errors": [],
                "validation_hash": None,
                "updated_at": _now(),
            })
            strategy["updated_at"] = draft["updated_at"]
            return self._public(strategy)

    async def validate(self, strategy_id: str) -> dict[str, Any]:
        async with self._guard:
            strategy = self._require(strategy_id)
            draft = strategy["draft"]
            result = validate_python_strategy(draft["source_text"])
            draft.update({
                "canonical_definition": result.canonical_definition,
                "validation_state": "VALIDATED" if result.valid else "INVALID",
                "validation_errors": list(result.errors),
                "validation_hash": result.validation_hash,
                "updated_at": _now(),
            })
            strategy["updated_at"] = draft["updated_at"]
            return self._public(strategy)

    async def publish(self, strategy_id: str) -> dict[str, Any]:
        async with self._guard:
            strategy = self._require(strategy_id)
            draft = strategy["draft"]
            if draft["source_format"] != "PYTHON":
                raise ValueError("rewrite the legacy draft as Python before publication")
            if draft["validation_state"] != "VALIDATED" or not draft["canonical_definition"] or not draft["validation_hash"]:
                raise ValueError("draft must pass validation before publication")
            if factor_references(draft["canonical_definition"]):
                raise ValueError("factor references require the persistent research library")
            revision = len(strategy["revisions"]) + 1
            revision_hash = _revision_hash(strategy_id,revision,draft["validation_hash"],{})
            record = {
                "strategy_id": strategy_id,
                "revision": revision,
                "source_format": "PYTHON",
                "source_text": draft["source_text"],
                "canonical_definition": draft["canonical_definition"],
                "compiler_id": "python_strategy_compiler",
                "compiler_version": COMPILER_VERSION,
                "validation_hash": draft["validation_hash"],
                "revision_hash": revision_hash,
                "state": "PUBLISHED",
                "created_at": _now(),
            }
            strategy["revisions"].append(record)
            strategy["state"] = "ACTIVE"
            strategy["current_revision"] = revision
            strategy["updated_at"] = record["created_at"]
            return self._public(strategy)

    async def set_state(self, strategy_id: str, state: str) -> dict[str, Any]:
        if state not in {"ACTIVE", "PAUSED", "ARCHIVED"}:
            raise ValueError("state must be ACTIVE, PAUSED, or ARCHIVED")
        async with self._guard:
            strategy = self._require(strategy_id)
            if state == "ACTIVE" and strategy["current_revision"] is None:
                raise ValueError("a revision must be published before activation")
            strategy["state"] = state
            strategy["updated_at"] = _now()
            return self._public(strategy)

    async def set_binding(
        self, strategy_id: str, revision: int, channel: str, connection_id: str | None,
        account_binding_id: str | None, route_preview: dict[str, Any], state: str,
    ) -> dict[str, Any]:
        async with self._guard:
            strategy = self._require(strategy_id)
            if not any(item["revision"] == revision for item in strategy["revisions"]):
                raise ValueError("strategy revision was not found")
            strategy["bindings"] = [item for item in strategy["bindings"] if not (item["revision"] == revision and item["channel"] == channel)]
            binding = {
                "binding_id": new_uuid7(), "strategy_id": strategy_id, "revision": revision,
                "channel": channel, "connection_id": connection_id, "account_binding_id": account_binding_id,
                "state": state, "route_preview": route_preview, "created_at": _now(),
            }
            strategy["bindings"].append(binding)
            strategy["updated_at"] = binding["created_at"]
            return self._public(strategy)

    @staticmethod
    def _empty_draft(strategy_id: str) -> dict[str, Any]:
        now = _now()
        return {
            "strategy_id": strategy_id, "source_format": "PYTHON", "source_text": "",
            "canonical_definition": None, "validation_state": "DRAFT", "validation_errors": [],
            "validation_hash": None, "created_at": now, "updated_at": now,
        }

    def _require(self, strategy_id: str) -> dict[str, Any]:
        value = self._strategies.get(strategy_id)
        if value is None:
            raise ValueError("strategy was not found")
        return value

    @staticmethod
    def _summary(value: dict[str, Any]) -> dict[str, Any]:
        draft = value["draft"]
        return {
            "strategy_id": value["strategy_id"], "name": value["name"], "state": value["state"],
            "current_revision": value["current_revision"], "draft_validation_state": draft["validation_state"],
            "updated_at": value["updated_at"],
        }

    def _public(self, value: dict[str, Any]) -> dict[str, Any]:
        return {**self._summary(value), "created_at": value["created_at"], "draft": dict(value["draft"]),
                "revisions": list(value["revisions"]), "bindings": list(value["bindings"])}

    async def close(self) -> None:
        return None


class PostgresUserStrategyAuthoringService:
    """PostgreSQL authority for Python drafts and immutable published revisions."""

    def __init__(self, database_url: str, *, factor_library=None) -> None:
        self._database_url = database_url
        self._factor_library=factor_library
        self._pool: Any | None = None
        self._guard = asyncio.Lock()

    async def create(self, name: str) -> dict[str, Any]:
        clean_name = name.strip()
        if not clean_name:
            raise ValueError("strategy name is required")
        strategy_id = new_uuid7()
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                exists = await connection.fetchval(
                    "select 1 from strategy.strategies where tenant_id = $1::uuid and lower(name) = lower($2)",
                    LOCAL_TENANT_ID, clean_name,
                )
                if exists:
                    raise ValueError("strategy name already exists")
                await connection.execute(
                    """
                    insert into strategy.strategies (strategy_id, tenant_id, owner_principal_id, name, state, current_revision)
                    values ($1::uuid, $2::uuid, $3::uuid, $4, 'DRAFT', null)
                    """,
                    strategy_id, LOCAL_TENANT_ID, _LOCAL_PRINCIPAL_ID, clean_name,
                )
                await connection.execute(
                    """
                    insert into strategy.user_strategy_drafts (strategy_id, source_format, source_text, validation_state)
                    values ($1::uuid, 'PYTHON', '', 'DRAFT')
                    """,
                    strategy_id,
                )
        value = await self.get(strategy_id)
        if value is None:
            raise ValueError("strategy creation was not committed")
        return value

    async def list(self) -> list[dict[str, Any]]:
        pool = await self._get_pool()
        rows = await pool.fetch(
            """
            select s.strategy_id, s.name, s.state, s.current_revision, s.updated_at, d.validation_state
              from strategy.strategies s
              join strategy.user_strategy_drafts d on d.strategy_id = s.strategy_id
             where s.tenant_id = $1::uuid
             order by s.updated_at desc
            """,
            LOCAL_TENANT_ID,
        )
        return [{
            "strategy_id": str(row["strategy_id"]), "name": row["name"], "state": row["state"],
            "current_revision": row["current_revision"], "draft_validation_state": row["validation_state"],
            "updated_at": row["updated_at"].isoformat(),
        } for row in rows]

    async def get(self, strategy_id: str) -> dict[str, Any] | None:
        pool = await self._get_pool()
        row = await pool.fetchrow(
            """
            select s.strategy_id, s.name, s.state, s.current_revision, s.created_at, s.updated_at,
                   d.source_format, d.source_text, d.canonical_definition, d.validation_state,
                   d.validation_errors, d.validation_hash, d.created_at as draft_created_at, d.updated_at as draft_updated_at
              from strategy.strategies s
              join strategy.user_strategy_drafts d on d.strategy_id = s.strategy_id
             where s.strategy_id = $1::uuid and s.tenant_id = $2::uuid
            """,
            strategy_id, LOCAL_TENANT_ID,
        )
        if row is None:
            return None
        revisions = await pool.fetch(
            """
            select revision, source_format, source_text, canonical_definition, compiler_id, compiler_version,
                   validation_hash, revision_hash, state, created_at
              from strategy.user_strategy_revisions
             where strategy_id = $1::uuid order by revision desc
            """, strategy_id,
        )
        bindings = await pool.fetch(
            """
            select binding_id, strategy_revision, channel, connection_id, account_binding_id, state,
                   route_preview, approved_at, created_at, updated_at
              from strategy.user_strategy_execution_bindings
             where strategy_id = $1::uuid order by created_at desc
            """, strategy_id,
        )
        return {
            "strategy_id": str(row["strategy_id"]), "name": row["name"], "state": row["state"],
            "current_revision": row["current_revision"], "created_at": row["created_at"].isoformat(),
            "updated_at": row["updated_at"].isoformat(),
            "draft": {
                "strategy_id": str(row["strategy_id"]), "source_format": row["source_format"],
                "source_text": row["source_text"], "canonical_definition": _json_object(row["canonical_definition"]),
                "validation_state": row["validation_state"], "validation_errors": _json_list(row["validation_errors"]),
                "validation_hash": row["validation_hash"], "created_at": row["draft_created_at"].isoformat(),
                "updated_at": row["draft_updated_at"].isoformat(),
            },
            "revisions": [{
                "strategy_id": strategy_id, "revision": item["revision"], "source_format": item["source_format"],
                "source_text": item["source_text"], "canonical_definition": _json_object(item["canonical_definition"]),
                "compiler_id": item["compiler_id"], "compiler_version": item["compiler_version"],
                "validation_hash": item["validation_hash"], "revision_hash": item["revision_hash"],
                "state": item["state"], "created_at": item["created_at"].isoformat(),
            } for item in revisions],
            "bindings": [{
                "binding_id": str(item["binding_id"]), "strategy_id": strategy_id, "revision": item["strategy_revision"],
                "channel": item["channel"], "connection_id": item["connection_id"],
                "account_binding_id": item["account_binding_id"], "state": item["state"],
                "route_preview": _json_object(item["route_preview"]) or {},
                "approved_at": item["approved_at"].isoformat() if item["approved_at"] else None,
                "created_at": item["created_at"].isoformat(), "updated_at": item["updated_at"].isoformat(),
            } for item in bindings],
        }

    async def save_draft(self, strategy_id: str, source_text: str) -> dict[str, Any]:
        await self._assert_exists(strategy_id)
        pool = await self._get_pool()
        await pool.execute(
            """
            update strategy.user_strategy_drafts
               set source_format = 'PYTHON', source_text = $1, canonical_definition = null, validation_state = 'DRAFT',
                   validation_errors = '[]'::jsonb, validation_hash = null, updated_at = now()
             where strategy_id = $2::uuid
            """, source_text, strategy_id,
        )
        await pool.execute("update strategy.strategies set updated_at = now() where strategy_id = $1::uuid", strategy_id)
        return (await self.get(strategy_id)) or {}

    async def validate(self, strategy_id: str) -> dict[str, Any]:
        value = await self.get(strategy_id)
        if value is None:
            raise ValueError("strategy was not found")
        result = validate_python_strategy(value["draft"]["source_text"])
        pool = await self._get_pool()
        outcome=await pool.execute(
            """
            update strategy.user_strategy_drafts
               set canonical_definition = $1::jsonb, validation_state = $2, validation_errors = $3::jsonb,
                   validation_hash = $4, updated_at = now()
             where strategy_id = $5::uuid and source_text=$6
            """,
            json.dumps(result.canonical_definition) if result.canonical_definition else None,
            "VALIDATED" if result.valid else "INVALID", json.dumps(list(result.errors)), result.validation_hash, strategy_id,value["draft"]["source_text"],
        )
        if outcome=="UPDATE 0":
            raise ValueError("strategy draft changed during validation; validate the current source")
        await pool.execute("update strategy.strategies set updated_at = now() where strategy_id = $1::uuid", strategy_id)
        return (await self.get(strategy_id)) or {}

    async def publish(self, strategy_id: str) -> dict[str, Any]:
        value = await self.get(strategy_id)
        if value is None:
            raise ValueError("strategy was not found")
        draft = value["draft"]
        if draft["source_format"] != "PYTHON":
            raise ValueError("rewrite the legacy draft as Python before publication")
        if draft["validation_state"] != "VALIDATED" or not draft["canonical_definition"] or not draft["validation_hash"]:
            raise ValueError("draft must pass validation before publication")
        compiled=validate_python_strategy(draft["source_text"])
        if not compiled.valid or compiled.validation_hash!=draft["validation_hash"]:
            raise ValueError("draft must be revalidated with the current compiler before publication")
        definition=json.loads(json.dumps(compiled.canonical_definition))
        references=factor_references(definition)
        frozen={}
        publication_ids={}
        if references and self._factor_library is None:
            raise ValueError("factor references require the persistent research library")
        for alias,reference in sorted(references.items()):
            factor,proof=await self._factor_library.load_reference(reference["factor_id"],reference["revision"])
            snapshot=await self._factor_library.snapshots.get(str(factor["dataset_snapshot_id"]))
            scope=definition["scope"]
            if (scope["timeframe"]!="1d" or scope["data_profile_id"]!=snapshot["provenance"]["data_use"]["data_profile_id"]
                    or scope["instrument_ids"]!=[snapshot["members"][0]["instrument_id"]]
                    or scope["asset_class"]!=snapshot["provenance"]["asset_class"]):
                raise ValueError("factor reference must match the strategy instrument, daily timeframe and data profile")
            frozen[alias]=proof
            publication_ids[alias]=str(factor["publication_id"])
        if frozen:
            definition["runtime_contract"]["factor_references"]=frozen
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                current=await connection.fetchrow("""select d.validation_hash,d.validation_state,d.source_text from strategy.strategies s
                    join strategy.user_strategy_drafts d using(strategy_id)
                    where s.strategy_id=$1::uuid and s.tenant_id=$2::uuid for update of s,d""",strategy_id,LOCAL_TENANT_ID)
                if (current is None or current["validation_state"]!="VALIDATED" or current["validation_hash"]!=draft["validation_hash"]
                        or current["source_text"]!=draft["source_text"]):
                    raise ValueError("strategy draft changed during publication; validate and publish the current draft")
                for alias,proof in sorted(frozen.items(),key=lambda item:(item[1]["factor_id"],item[1]["revision"],item[0])):
                    valid=await connection.fetchval("""select pub.publication_id from factor.factor_revisions fr
                        join factor.factor_publications pub on pub.factor_id=fr.factor_id and pub.factor_revision=fr.revision
                        where fr.factor_id=$1::uuid and fr.revision=$2 and fr.state='PUBLISHED' and pub.channel='RESEARCH'
                          and pub.state='PUBLISHED' and pub.validation_id=$3::uuid for share of fr,pub""",
                        proof["factor_id"],proof["revision"],proof["validation_report_id"])
                    if str(valid)!=publication_ids[alias]:
                        raise ValueError("factor reference was revoked or changed during strategy publication")
                revision = int(await connection.fetchval(
                    "select coalesce(max(revision), 0) + 1 from strategy.user_strategy_revisions where strategy_id = $1::uuid",
                    strategy_id,
                ))
                revision_hash = _revision_hash(strategy_id,revision,draft["validation_hash"],frozen)
                await connection.execute(
                    """
                    insert into strategy.user_strategy_revisions (
                        strategy_id, revision, source_format, source_text, canonical_definition,
                        compiler_id, compiler_version, validation_hash, revision_hash, state
                    ) values (
                        $1::uuid, $2, 'PYTHON', $3, $4::jsonb,
                        'python_strategy_compiler', $7, $5, $6, 'PUBLISHED'
                    )
                    """,
                    strategy_id, revision, draft["source_text"], json.dumps(definition),
                    draft["validation_hash"], revision_hash,COMPILER_VERSION,
                )
                for alias,proof in frozen.items():
                    await connection.execute("""insert into strategy.user_strategy_factor_references(strategy_id,strategy_revision,alias,
                        factor_id,factor_revision,publication_id,validation_id,proof_json)
                        values ($1::uuid,$2,$3,$4::uuid,$5,$6::uuid,$7::uuid,$8::jsonb)""",strategy_id,revision,alias,
                        proof["factor_id"],proof["revision"],publication_ids[alias],proof["validation_report_id"],json.dumps(proof))
                await connection.execute(
                    "update strategy.strategies set current_revision = $1, state = 'ACTIVE', updated_at = now() where strategy_id = $2::uuid",
                    revision, strategy_id,
                )
        return (await self.get(strategy_id)) or {}

    async def set_state(self, strategy_id: str, state: str) -> dict[str, Any]:
        if state not in {"ACTIVE", "PAUSED", "ARCHIVED"}:
            raise ValueError("state must be ACTIVE, PAUSED, or ARCHIVED")
        value = await self.get(strategy_id)
        if value is None:
            raise ValueError("strategy was not found")
        if state == "ACTIVE" and value["current_revision"] is None:
            raise ValueError("a revision must be published before activation")
        pool = await self._get_pool()
        await pool.execute("update strategy.strategies set state = $1, updated_at = now() where strategy_id = $2::uuid", state, strategy_id)
        return (await self.get(strategy_id)) or {}

    async def set_binding(
        self, strategy_id: str, revision: int, channel: str, connection_id: str | None,
        account_binding_id: str | None, route_preview: dict[str, Any], state: str,
    ) -> dict[str, Any]:
        if channel not in {"RESEARCH", "PAPER", "LIVE"}:
            raise ValueError("channel must be RESEARCH, PAPER, or LIVE")
        value = await self.get(strategy_id)
        if value is None or not any(item["revision"] == revision for item in value["revisions"]):
            raise ValueError("strategy revision was not found")
        if channel == "RESEARCH":
            connection_id, account_binding_id, state = None, None, "VALID"
        if channel in {"PAPER", "LIVE"} and (not connection_id or not account_binding_id or state != "VALID"):
            raise ValueError("a valid connection and account binding are required")
        pool = await self._get_pool()
        await pool.execute(
            """
            insert into strategy.user_strategy_execution_bindings (
                binding_id, strategy_id, strategy_revision, channel, connection_id, account_binding_id,
                state, route_preview, approved_at
            ) values ($1::uuid, $2::uuid, $3, $4, $5, $6, $7, $8::jsonb,
                      case when $7 = 'VALID' then now() else null end)
            on conflict (strategy_id, strategy_revision, channel) do update
                set connection_id = excluded.connection_id, account_binding_id = excluded.account_binding_id,
                    state = excluded.state, route_preview = excluded.route_preview,
                    approved_at = excluded.approved_at, updated_at = now()
            """,
            new_uuid7(), strategy_id, revision, channel, connection_id, account_binding_id,
            state, json.dumps(route_preview),
        )
        return (await self.get(strategy_id)) or {}

    async def _assert_exists(self, strategy_id: str) -> None:
        pool = await self._get_pool()
        exists = await pool.fetchval(
            "select 1 from strategy.user_strategy_drafts where strategy_id = $1::uuid", strategy_id,
        )
        if not exists:
            raise ValueError("strategy was not found")

    async def _get_pool(self) -> Any:
        if self._pool is not None:
            return self._pool
        async with self._guard:
            if self._pool is None:
                import asyncpg
                self._pool = await asyncpg.create_pool(self._database_url, min_size=1, max_size=4)
        return self._pool

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None


__all__ = ["MemoryUserStrategyAuthoringService", "PostgresUserStrategyAuthoringService"]
