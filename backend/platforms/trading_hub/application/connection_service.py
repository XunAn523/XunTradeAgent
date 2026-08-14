"""Broker connection and account-binding catalog above the adapter factory.

The catalog intentionally contains no credential values.  ``secret_ref`` is a
reference for a future secret store and external routes remain ``RESERVED``
until their concrete adapter and connection health check are installed.
"""

from __future__ import annotations

import json
from typing import Any

from platforms.data_hub.domain.instrument import AssetClass
from platforms.shared.kernel.errors import TradingBrokerNotAvailableError
from platforms.trading_hub.application.order_service import TradingOrderService


_STATIC_CONNECTIONS: tuple[dict[str, object], ...] = (
    {
        "connection_id": "paper_local",
        "broker_id": "paper_simulator",
        "broker_kind": "paper_simulator",
        "display_name": "Local Paper Broker",
        "execution_mode": "PAPER",
        "state": "ENABLED",
        "asset_classes": ["EQUITY", "FUTURE", "FX_SPOT", "FX_FORWARD"],
        "connection_required": False,
    },
    {
        "connection_id": "qmt_reserved",
        "broker_id": None,
        "broker_kind": "qmt",
        "display_name": "QMT / MiniQMT",
        "execution_mode": "LIVE",
        "state": "RESERVED",
        "asset_classes": ["EQUITY", "FUTURE"],
        "connection_required": True,
    },
    {
        "connection_id": "mt5_reserved",
        "broker_id": None,
        "broker_kind": "mt5",
        "display_name": "MetaTrader 5",
        "execution_mode": "LIVE",
        "state": "RESERVED",
        "asset_classes": ["FX_SPOT", "FX_FORWARD", "FUTURE"],
        "connection_required": True,
    },
    {
        "connection_id": "ctp_reserved",
        "broker_id": None,
        "broker_kind": "ctp",
        "display_name": "CTP Futures",
        "execution_mode": "LIVE",
        "state": "RESERVED",
        "asset_classes": ["FUTURE"],
        "connection_required": True,
    },
    {
        "connection_id": "ibkr_reserved",
        "broker_id": None,
        "broker_kind": "ibkr",
        "display_name": "Interactive Brokers",
        "execution_mode": "LIVE",
        "state": "RESERVED",
        "asset_classes": ["EQUITY", "FUTURE", "FX_SPOT", "FX_FORWARD"],
        "connection_required": True,
    },
)

_STATIC_ACCOUNTS: tuple[dict[str, object], ...] = (
    {
        "account_binding_id": "paper_default",
        "connection_id": "paper_local",
        "account_alias": "Local paper account",
        "account_ref": "local-paper",
        "asset_scope": [],
        "state": "ENABLED",
    },
)


def _json(value: Any, default: object) -> object:
    if value is None:
        return default
    return json.loads(value) if isinstance(value, str) else value


class TradingConnectionService:
    """Memory catalog suitable for tests and local non-persistent sessions."""

    def __init__(self, orders: TradingOrderService) -> None:
        self._orders = orders

    async def list_connections(self) -> list[dict[str, object]]:
        configured = {str(item["broker_id"]): item for item in self._orders.list_capabilities()}
        result: list[dict[str, object]] = []
        for connection in _STATIC_CONNECTIONS:
            item = dict(connection)
            capability = configured.get(str(item.get("broker_id")))
            if capability is not None:
                item["state"] = capability["status"]
                item["display_name"] = capability["display_name"]
                item["execution_mode"] = capability["execution_mode"]
                item["asset_classes"] = capability["asset_classes"]
            result.append(item)
        return result

    async def list_accounts(self, connection_id: str) -> list[dict[str, object]]:
        await self._connection(connection_id)
        return [dict(item) for item in _STATIC_ACCOUNTS if item["connection_id"] == connection_id]

    async def resolve_broker(self, connection_id: str, account_binding_id: str) -> str:
        connection = await self._connection(connection_id)
        if connection["state"] != "ENABLED" or not connection.get("broker_id"):
            raise TradingBrokerNotAvailableError(
                f"Connection '{connection_id}' is not configured for execution"
            )
        accounts = await self.list_accounts(connection_id)
        account = next((item for item in accounts if item["account_binding_id"] == account_binding_id), None)
        if account is None or account["state"] != "ENABLED":
            raise TradingBrokerNotAvailableError("The selected trading account is not enabled")
        return str(connection["broker_id"])

    async def preview_route(
        self, connection_id: str, account_binding_id: str, asset_class: AssetClass | None = None
    ) -> dict[str, object]:
        broker_id = await self.resolve_broker(connection_id, account_binding_id)
        capability = self._orders.preview_route(broker_id, asset_class)
        return {
            "valid": True,
            "connection_id": connection_id,
            "account_binding_id": account_binding_id,
            "broker_id": broker_id,
            "capability": capability,
        }

    async def _connection(self, connection_id: str) -> dict[str, object]:
        connections = await self.list_connections()
        found = next((item for item in connections if item["connection_id"] == connection_id), None)
        if found is None:
            raise TradingBrokerNotAvailableError("Trading connection was not found")
        return found

    async def close(self) -> None:
        return None


class PostgresTradingConnectionService(TradingConnectionService):
    """PostgreSQL-backed connection/account catalog; adapter execution stays shared."""

    def __init__(self, orders: TradingOrderService, database_url: str) -> None:
        super().__init__(orders)
        self._database_url = database_url
        self._pool: Any | None = None

    async def _get_pool(self) -> Any:
        if self._pool is None:
            import asyncpg

            self._pool = await asyncpg.create_pool(self._database_url, min_size=1, max_size=3)
        return self._pool

    async def list_connections(self) -> list[dict[str, object]]:
        pool = await self._get_pool()
        rows = await pool.fetch(
            """
            select connection_id, broker_id, broker_kind, display_name, execution_mode, state,
                   config_public, capability_snapshot
              from trading.broker_connections
             order by case when state = 'ENABLED' then 0 when state = 'RESERVED' then 1 else 2 end,
                      display_name
            """
        )
        configured = {str(item["broker_id"]): item for item in self._orders.list_capabilities()}
        result: list[dict[str, object]] = []
        for row in rows:
            config_public = _json(row["config_public"], {})
            capability_snapshot = _json(row["capability_snapshot"], {})
            config = config_public if isinstance(config_public, dict) else {}
            snapshot = capability_snapshot if isinstance(capability_snapshot, dict) else {}
            adapter_capability = configured.get(str(row["broker_id"]))
            result.append({
                "connection_id": row["connection_id"],
                "broker_id": row["broker_id"],
                "broker_kind": row["broker_kind"],
                "display_name": row["display_name"],
                "execution_mode": row["execution_mode"],
                "state": row["state"],
                "config_public": config,
                "capability_snapshot": snapshot,
                # Adapter capabilities are the runtime authority.  The database
                # snapshot remains valuable for an unconfigured reserved route.
                "asset_classes": adapter_capability["asset_classes"] if adapter_capability else snapshot.get("asset_classes", []),
                "connection_required": bool(config.get("connection_required", True)),
            })
        existing_ids = {str(item["connection_id"]) for item in result}
        # Keep the factory extension points visible before credentials or a
        # concrete adapter are installed.  They cannot be selected for orders
        # because their state is RESERVED.
        result.extend(dict(item) for item in _STATIC_CONNECTIONS if item["connection_id"] not in existing_ids)
        return result

    async def list_accounts(self, connection_id: str) -> list[dict[str, object]]:
        pool = await self._get_pool()
        exists = await pool.fetchval(
            "select 1 from trading.broker_connections where connection_id = $1", connection_id
        )
        if not exists:
            raise TradingBrokerNotAvailableError("Trading connection was not found")
        rows = await pool.fetch(
            """
            select account_binding_id, connection_id, account_alias, account_ref, asset_scope, state
              from trading.account_bindings where connection_id = $1
             order by account_alias
            """,
            connection_id,
        )
        return [{
            "account_binding_id": row["account_binding_id"],
            "connection_id": row["connection_id"],
            "account_alias": row["account_alias"],
            "account_ref": row["account_ref"],
            "asset_scope": _json(row["asset_scope"], []),
            "state": row["state"],
        } for row in rows]

    async def resolve_broker(self, connection_id: str, account_binding_id: str) -> str:
        pool = await self._get_pool()
        row = await pool.fetchrow(
            """
            select c.broker_id, c.state as connection_state, a.state as account_state
              from trading.broker_connections c
              join trading.account_bindings a on a.connection_id = c.connection_id
             where c.connection_id = $1 and a.account_binding_id = $2
            """,
            connection_id, account_binding_id,
        )
        if row is None:
            raise TradingBrokerNotAvailableError("Trading connection or account was not found")
        if row["connection_state"] != "ENABLED" or row["account_state"] != "ENABLED" or not row["broker_id"]:
            raise TradingBrokerNotAvailableError("The selected connection is not enabled for execution")
        return str(row["broker_id"])

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None
