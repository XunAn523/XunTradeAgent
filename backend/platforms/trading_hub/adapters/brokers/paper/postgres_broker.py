"""PostgreSQL-backed Paper Broker with transactional order/outbox persistence."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from decimal import Decimal
from dataclasses import replace
from typing import Any

from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID, PostgresOutboxRepository
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.kernel.errors import TradingBrokerNotAvailableError
from platforms.trading_hub.domain.order_identity import ORDER_REQUEST_VERSION,OrderIdentityConflict,client_key,order_request_hash
from platforms.trading_hub.domain.models import (
    BrokerCapability,
    BrokerOrder,
    BrokerStatus,
    ExecutionMode,
    OrderIntent,
    OrderSide,
    OrderStatus,
    OrderType,
    QuoteSnapshot,
    TimeInForce,
)


_PAPER_ACCOUNT_ID = "00000000-0000-0000-0000-000000000010"


class PostgresPaperBroker:
    _broker_id = "paper_simulator"

    def __init__(self, database_url: str) -> None:
        self._database_url = database_url
        self._pool: Any | None = None
        self._guard = asyncio.Lock()
        self._outbox = PostgresOutboxRepository(database_url)

    def capability(self) -> BrokerCapability:
        return BrokerCapability(
            broker_id=self._broker_id,
            display_name="本地 Paper Broker",
            status=BrokerStatus.ENABLED,
            execution_mode=ExecutionMode.PAPER,
            asset_classes=frozenset(AssetClass),
            supports_market_orders=True,
            supports_limit_orders=True,
            supports_stop_loss=True,
            supports_take_profit=True,
            supports_positions=True,
            connection_required=False,
        )

    async def existing(self,intent:OrderIntent) -> BrokerOrder | None:
        if intent.client_order_id is None:
            return None
        pool=await self._get_pool()
        return await self._existing(pool,intent,client_key(intent.client_order_id),order_request_hash(intent))

    async def _existing(self,connection,intent,key,identity,*,adopt=False):
        record=await connection.fetchrow("""select orders.order_id,orders.status,orders.submitted_at,orders.broker_order_id,intent.*
            from trading.order_intents intent join trading.orders orders using(order_intent_id)
            join trading.accounts account using(account_id)
            where intent.tenant_id=$3::uuid and account.tenant_id=$3::uuid and intent.account_id=$1::uuid and intent.client_order_id=$2""",
            _PAPER_ACCOUNT_ID,key,LOCAL_TENANT_ID)
        if record is None:
            return None
        order=self._order_from_record(record,'同一请求的原始 Paper 订单收据。')
        original=order_request_hash(order.intent,source_type=record['source_type'],source_id=record['source_id'])
        if (original!=identity or (record['request_hash'] is not None and
            (record['request_hash_version']!=ORDER_REQUEST_VERSION or record['request_hash']!=original))):
            raise OrderIdentityConflict('Idempotency-Key belongs to a different order request or incompatible receipt')
        if adopt and record['request_hash'] is None:
            await connection.execute('update trading.order_intents set request_hash=$2,request_hash_version=$3 where order_intent_id=$1::uuid',
                record['order_intent_id'],identity,ORDER_REQUEST_VERSION)
        return order

    async def submit(self, intent: OrderIntent) -> BrokerOrder:
        client_order_id = client_key(new_uuid7() if intent.client_order_id is None else intent.client_order_id)
        intent=replace(intent,client_order_id=client_order_id)
        identity=order_request_hash(intent)
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))',
                    f'paper-order:{LOCAL_TENANT_ID}:{_PAPER_ACCOUNT_ID}:{client_order_id}')
                existing=await self._existing(connection,intent,client_order_id,identity,adopt=True)
                if existing is not None:
                    return existing
                account=await connection.fetchrow("select state from trading.accounts where account_id=$1::uuid and tenant_id=$2::uuid for share",
                    _PAPER_ACCOUNT_ID,LOCAL_TENANT_ID)
                if account is None or account['state']!='ACTIVE':
                    raise TradingBrokerNotAvailableError('Paper account is not active')
                intent_id = new_uuid7()
                order_id = new_uuid7()
                quote = intent.quote.to_dict()
                await connection.execute(
                    """
                    insert into trading.order_intents (
                        order_intent_id, tenant_id, account_id, client_order_id, source_type, instrument_id,
                        side, order_type, quantity, limit_price, stop_loss_price, take_profit_price, time_in_force,
                        quote_snapshot, state,request_hash,request_hash_version
                    ) values ($1::uuid, $2::uuid, $3::uuid, $4, 'MANUAL', $5, $6, $7, $8, $9, $10, $11,
                              $12, $13::jsonb, 'ACCEPTED',$14,$15)
                    """,
                    intent_id, LOCAL_TENANT_ID, _PAPER_ACCOUNT_ID, client_order_id,
                    intent.instrument_id, intent.side.value, intent.order_type.value, intent.quantity,
                    intent.limit_price, intent.stop_loss_price, intent.take_profit_price,
                    intent.time_in_force.value, json.dumps(quote),identity,ORDER_REQUEST_VERSION,
                )
                submitted_at = datetime.now(timezone.utc)
                await connection.execute(
                    """
                    insert into trading.orders (order_id, order_intent_id, broker_id, status, submitted_at)
                    values ($1::uuid, $2::uuid, $3, 'ACCEPTED', $4)
                    """,
                    order_id, intent_id, self._broker_id, submitted_at,
                )
                await connection.execute(
                    """
                    insert into trading.order_events (order_id, sequence, event_id, event_type, payload)
                    values ($1::uuid, 1, $2::uuid, 'order.accepted', $3::jsonb)
                    """,
                    order_id, new_uuid7(), json.dumps({"client_order_id": client_order_id, "quote": quote}),
                )
                await connection.execute(
                    """
                    insert into core.audit_events (
                        audit_id, tenant_id, aggregate_type, aggregate_id, event_type, payload
                    ) values ($1::uuid, $2::uuid, 'order', $3, 'order.accepted', $4::jsonb)
                    """,
                    new_uuid7(), LOCAL_TENANT_ID, order_id,
                    json.dumps({"order_intent_id": intent_id, "client_order_id": client_order_id}),
                )
                event = EventEnvelope.create(
                    "trading.order.changed.v1",
                    {"order_id": order_id, "sequence": 1, "status": "ACCEPTED"},
                    dedup_key=f"{order_id}:1",
                    tenant_id=LOCAL_TENANT_ID,
                )
                await self._outbox.append(
                    event, aggregate_type="order", aggregate_id=order_id, connection=connection
                )
        return BrokerOrder(
            order_id=order_id,
            broker_id=self._broker_id,
            status=OrderStatus.ACCEPTED,
            intent=intent,
            submitted_at=submitted_at,
            broker_order_id=None,
            message="Paper 订单已持久化受理，等待下一根符合条件的已收盘 K 线撮合。",
        )

    async def list_orders(self) -> list[BrokerOrder]:
        pool = await self._get_pool()
        rows = await pool.fetch(
            """
            select orders.order_id, orders.status, orders.submitted_at, orders.broker_order_id, intent.*
              from trading.orders orders
              join trading.order_intents intent on intent.order_intent_id = orders.order_intent_id
              join trading.accounts account on account.account_id=intent.account_id
             where orders.broker_id = $1 and intent.account_id = $2::uuid
               and intent.tenant_id=$3::uuid and account.tenant_id=$3::uuid
             order by orders.submitted_at desc
            """,
            self._broker_id,
            _PAPER_ACCOUNT_ID,
            LOCAL_TENANT_ID,
        )
        return [self._order_from_record(row, "Paper 订单持久化记录") for row in rows]

    async def close(self) -> None:
        await self._outbox.close()
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def _get_pool(self) -> Any:
        if self._pool is not None:
            return self._pool
        async with self._guard:
            if self._pool is None:
                import asyncpg

                self._pool = await asyncpg.create_pool(self._database_url, min_size=1, max_size=4,timeout=5,command_timeout=5)
        return self._pool

    def _order_from_record(self, record: Any, message: str) -> BrokerOrder:
        quote_data = record["quote_snapshot"]
        if not isinstance(quote_data, dict):
            quote_data = json.loads(quote_data)
        quote = QuoteSnapshot(
            provider_id=quote_data["provider_id"],
            instrument_id=quote_data["instrument_id"],
            timeframe=CanonicalTimeframe(quote_data["timeframe"]),
            price=Decimal(quote_data["price"]),
            observed_at=datetime.fromisoformat(quote_data["observed_at"]),
            source_hash=quote_data["source_hash"],
        )
        intent = OrderIntent(
            instrument_id=record["instrument_id"],
            asset_class=AssetClass(record["instrument_id"].split(":", 1)[0]),
            side=OrderSide(record["side"]),
            order_type=OrderType(record["order_type"]),
            quantity=Decimal(str(record["quantity"])),
            limit_price=Decimal(str(record["limit_price"])) if record["limit_price"] is not None else None,
            stop_loss_price=Decimal(str(record["stop_loss_price"])) if record["stop_loss_price"] is not None else None,
            take_profit_price=Decimal(str(record["take_profit_price"])) if record["take_profit_price"] is not None else None,
            time_in_force=TimeInForce(record["time_in_force"]),
            quote=quote,
            client_order_id=record["client_order_id"],
        )
        return BrokerOrder(
            order_id=str(record["order_id"]),
            broker_id=self._broker_id,
            status=OrderStatus(record["status"]),
            intent=intent,
            submitted_at=record["submitted_at"],
            broker_order_id=record["broker_order_id"],
            message=message,
        )
