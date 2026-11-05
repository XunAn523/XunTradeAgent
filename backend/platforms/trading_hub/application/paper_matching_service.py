"""Idempotent next-eligible-bar Paper matching backed by PostgreSQL.

The matcher is intentionally an asynchronous projection consumer.  It never
matches from a browser request: an accepted order is filled only on a later
closed canonical bar, and all fill, position, cash, lot, protective-rule,
order-event, audit, and outbox changes commit in one PostgreSQL transaction.
"""

from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from typing import Any

from platforms.data_hub.domain.canonical_market_bar import CanonicalMarketBar
from platforms.data_hub.application.data_policy import resolve_profile
from platforms.data_hub.domain.data_use import DataUse, require_data_use
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID, PostgresOutboxRepository
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7


class PostgresPaperMatchingService:
    """Matches persistent Paper orders and their optional protective exits."""

    def __init__(self, database_url: str) -> None:
        self._database_url = database_url
        self._pool: Any | None = None
        self._guard = asyncio.Lock()
        self._outbox = PostgresOutboxRepository(database_url)

    async def match_closed_bar(self, bar: CanonicalMarketBar, *, connection=None) -> int:
        """Apply a closed bar once.

        Repeated Kafka deliveries are safe: rows are locked, the source order
        must still be ``ACCEPTED``, and a protective rule can transition out of
        ``ACTIVE`` only once.  Existing positions are re-read under the same
        transaction so a rule never manufactures a second exit position.
        """
        if not bar.is_closed:
            return 0
        if connection is not None:
            if not connection.is_in_transaction():
                raise ValueError('Paper matching requires an active transaction')
            return await self._match_transaction(connection,bar)
        pool = await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                return await self._match_transaction(connection,bar)

    async def _match_transaction(self,connection,bar):
        profile = await resolve_profile(connection, bar.source.provider_id, bar.instrument_id.split(":", 1)[0])
        require_data_use(bar.source.provider_id, DataUse.PAPER, profile=profile)
        matched = await self._match_protective_rules(connection, bar)
        candidates = await connection.fetch(
            """
            select orders.order_id, orders.order_intent_id, intent.account_id, intent.side,
                   intent.order_type, intent.quantity, intent.limit_price, intent.instrument_id,
                   intent.stop_loss_price, intent.take_profit_price
              from trading.orders orders
              join trading.order_intents intent on intent.order_intent_id=orders.order_intent_id
              join trading.accounts account on account.account_id=intent.account_id
             where orders.broker_id='paper_simulator' and orders.status='ACCEPTED'
               and intent.instrument_id=$1 and orders.submitted_at<=$2
               and intent.tenant_id=$3::uuid and account.tenant_id=$3::uuid
               and intent.quote_snapshot->>'provider_id'=$4 and intent.quote_snapshot->>'timeframe'=$5
             for update of orders skip locked
            """,bar.instrument_id,bar.open_time,LOCAL_TENANT_ID,bar.source.provider_id,bar.timeframe.value)
        for row in candidates:
            price = self._eligible_price(row, bar)
            if price is None:
                continue
            await self._fill_entry_order(connection, row, bar, price)
            matched += 1
        return matched

    @staticmethod
    def _eligible_price(record: Any, bar: CanonicalMarketBar) -> Decimal | None:
        if record["order_type"] == "MARKET":
            return bar.open
        limit = Decimal(str(record["limit_price"]))
        if record["side"] == "BUY" and bar.low <= limit:
            return min(bar.open, limit)
        if record["side"] == "SELL" and bar.high >= limit:
            return max(bar.open, limit)
        return None

    async def _match_protective_rules(self, connection: Any, bar: CanonicalMarketBar) -> int:
        rules = await connection.fetch(
            """
            select rule.protective_exit_id,rule.account_id,rule.instrument_id,rule.origin_order_id,rule.entry_side,
                   rule.remaining_quantity,rule.stop_loss_price,rule.take_profit_price
              from trading.protective_exit_rules rule
              join trading.orders origin on origin.order_id=rule.origin_order_id
              join trading.order_intents intent on intent.order_intent_id=origin.order_intent_id
              join trading.accounts account on account.account_id=rule.account_id
             where rule.instrument_id=$1 and rule.state='ACTIVE' and rule.created_at<=$2
               and rule.tenant_id=$3::uuid and intent.tenant_id=$3::uuid and account.tenant_id=$3::uuid
               and intent.quote_snapshot->>'provider_id'=$4 and intent.quote_snapshot->>'timeframe'=$5
             for update of rule skip locked
            """,
            bar.instrument_id,
            bar.open_time,LOCAL_TENANT_ID,bar.source.provider_id,bar.timeframe.value,
        )
        matched = 0
        for rule in rules:
            trigger = self._protective_trigger(rule, bar)
            if trigger is None:
                continue
            trigger_type, price = trigger
            position = await connection.fetchrow(
                """
                select net_quantity from trading.positions
                 where account_id = $1::uuid and instrument_id = $2
                 for update
                """,
                rule["account_id"], rule["instrument_id"],
            )
            net_quantity = Decimal(str(position["net_quantity"])) if position else Decimal("0")
            expected_sign = Decimal("1") if rule["entry_side"] == "BUY" else Decimal("-1")
            if net_quantity == 0 or (net_quantity * expected_sign) <= 0:
                await connection.execute(
                    """update trading.protective_exit_rules
                          set state = 'CANCELLED', triggered_at = now()
                        where protective_exit_id = $1::uuid and state = 'ACTIVE'""",
                    rule["protective_exit_id"],
                )
                continue
            quantity = min(abs(net_quantity), Decimal(str(rule["remaining_quantity"])))
            exit_order_id = await self._create_protective_exit_order(
                connection, rule, bar, quantity, trigger_type, price
            )
            await connection.execute(
                """
                update trading.protective_exit_rules
                   set state = 'TRIGGERED', triggered_by = $2, exit_order_id = $3::uuid,
                       remaining_quantity = 0, triggered_at = $4
                 where protective_exit_id = $1::uuid and state = 'ACTIVE'
                """,
                rule["protective_exit_id"], trigger_type, exit_order_id, bar.close_time,
            )
            matched += 1
        return matched

    @staticmethod
    def _protective_trigger(rule: Any, bar: CanonicalMarketBar) -> tuple[str, Decimal] | None:
        """Return a conservative exit.  Same-bar SL/TP conflicts always choose SL."""
        entry_side = rule["entry_side"]
        stop = Decimal(str(rule["stop_loss_price"])) if rule["stop_loss_price"] is not None else None
        take = Decimal(str(rule["take_profit_price"])) if rule["take_profit_price"] is not None else None
        if entry_side == "BUY":
            if stop is not None and bar.low <= stop:
                return "STOP_LOSS", min(bar.open, stop)
            if take is not None and bar.high >= take:
                return "TAKE_PROFIT", max(bar.open, take)
        else:
            if stop is not None and bar.high >= stop:
                return "STOP_LOSS", max(bar.open, stop)
            if take is not None and bar.low <= take:
                return "TAKE_PROFIT", min(bar.open, take)
        return None

    async def _fill_entry_order(
        self, connection: Any, record: Any, bar: CanonicalMarketBar, price: Decimal
    ) -> None:
        order_id = str(record["order_id"])
        updated = await connection.execute(
            """
            update trading.orders
               set status = 'FILLED', completed_at = $2, updated_at = now()
             where order_id = $1::uuid and status = 'ACCEPTED'
            """,
            order_id, bar.close_time,
        )
        if updated != "UPDATE 1":
            return
        quantity = Decimal(str(record["quantity"]))
        await self._record_fill(
            connection, order_id=order_id, account_id=str(record["account_id"]),
            instrument_id=record["instrument_id"], side=record["side"], quantity=quantity,
            price=price, bar=bar, sequence=2,
        )
        if record["stop_loss_price"] is not None or record["take_profit_price"] is not None:
            await connection.execute(
                """
                insert into trading.protective_exit_rules (
                    protective_exit_id, tenant_id, account_id, instrument_id, origin_order_id, entry_side,
                    remaining_quantity, stop_loss_price, take_profit_price, state
                ) values ($1::uuid, $2::uuid, $3::uuid, $4, $5::uuid, $6, $7, $8, $9, 'ACTIVE')
                on conflict (origin_order_id) do nothing
                """,
                new_uuid7(), LOCAL_TENANT_ID, record["account_id"], record["instrument_id"], order_id,
                record["side"], quantity, record["stop_loss_price"], record["take_profit_price"],
            )

    async def _create_protective_exit_order(
        self,
        connection: Any,
        rule: Any,
        bar: CanonicalMarketBar,
        quantity: Decimal,
        trigger_type: str,
        price: Decimal,
    ) -> str:
        order_id = new_uuid7()
        intent_id = new_uuid7()
        side = "SELL" if rule["entry_side"] == "BUY" else "BUY"
        quote = {
            "provider_id": bar.source.provider_id,
            "instrument_id": bar.instrument_id,
            "timeframe": bar.timeframe.value,
            "price": str(price),
            "observed_at": bar.close_time.isoformat(),
            "source_hash": f"bar-revision:{bar.revision}",
        }
        client_order_id = f"protective:{rule['protective_exit_id']}:{bar.open_time.isoformat()}"
        await connection.execute(
            """
            insert into trading.order_intents (
                order_intent_id, tenant_id, account_id, client_order_id, source_type, source_id, instrument_id,
                side, order_type, quantity, limit_price, stop_loss_price, take_profit_price, time_in_force,
                quote_snapshot, state
            ) values ($1::uuid, $2::uuid, $3::uuid, $4, 'MANUAL', $5, $6, $7, 'MARKET', $8,
                      null, null, null, 'GTC', $9::jsonb, 'ACCEPTED')
            """,
            intent_id, LOCAL_TENANT_ID, rule["account_id"], client_order_id,
            str(rule["protective_exit_id"]), rule["instrument_id"], side, quantity, json.dumps(quote),
        )
        await connection.execute(
            """
            insert into trading.orders (
                order_id, order_intent_id, broker_id, status, submitted_at, completed_at
            ) values ($1::uuid, $2::uuid, 'paper_simulator', 'FILLED', $3, $3)
            """,
            order_id, intent_id, bar.close_time,
        )
        await connection.execute(
            """
            insert into trading.order_events (order_id, sequence, event_id, event_type, payload, occurred_at)
            values ($1::uuid, 1, $2::uuid, 'order.accepted', $3::jsonb, $4)
            """,
            order_id, new_uuid7(), json.dumps({"protective_exit_id": str(rule["protective_exit_id"]), "trigger": trigger_type}),
            bar.close_time,
        )
        await self._record_fill(
            connection, order_id=order_id, account_id=str(rule["account_id"]), instrument_id=rule["instrument_id"],
            side=side, quantity=quantity, price=price, bar=bar, sequence=2,
        )
        return order_id

    async def _record_fill(
        self,
        connection: Any,
        *,
        order_id: str,
        account_id: str,
        instrument_id: str,
        side: str,
        quantity: Decimal,
        price: Decimal,
        bar: CanonicalMarketBar,
        sequence: int,
    ) -> None:
        fill_id = new_uuid7()
        await connection.execute(
            """
            insert into trading.fills (
                fill_id, order_id, instrument_id, quantity, price, currency, market_revision, filled_at
            ) values ($1::uuid, $2::uuid, $3, $4, $5, $6, $7, $8)
            on conflict (order_id, filled_at, quantity, price) do nothing
            """,
            fill_id, order_id, instrument_id, quantity, price, bar.price_currency, bar.revision, bar.close_time,
        )
        previous = await connection.fetchrow(
            """
            select net_quantity, average_open_price, realized_pnl
              from trading.positions
             where account_id = $1::uuid and instrument_id = $2
             for update
            """,
            account_id, instrument_id,
        )
        signed_quantity = quantity if side == "BUY" else -quantity
        previous_quantity = Decimal(str(previous["net_quantity"])) if previous else Decimal("0")
        previous_average = (
            Decimal(str(previous["average_open_price"]))
            if previous and previous["average_open_price"] is not None else None
        )
        realized = Decimal(str(previous["realized_pnl"])) if previous else Decimal("0")
        if previous_quantity > 0 and signed_quantity < 0:
            realized += min(previous_quantity, -signed_quantity) * (price - (previous_average or price))
        elif previous_quantity < 0 and signed_quantity > 0:
            realized += min(-previous_quantity, signed_quantity) * ((previous_average or price) - price)
        next_quantity = previous_quantity + signed_quantity
        average = self._next_average(previous_quantity, previous_average, signed_quantity, price)
        await connection.execute(
            """
            insert into trading.positions (
                account_id, instrument_id, net_quantity, average_open_price, realized_pnl, updated_at
            ) values ($1::uuid, $2, $3, $4, $5, now())
            on conflict (account_id, instrument_id) do update
                set net_quantity = excluded.net_quantity,
                    average_open_price = excluded.average_open_price,
                    realized_pnl = excluded.realized_pnl,
                    updated_at = now()
            """,
            account_id, instrument_id, next_quantity, average, realized,
        )
        await self._update_lots(connection, account_id, instrument_id, side, quantity, price, fill_id, bar)
        cash_delta = -(quantity * price) if side == "BUY" else quantity * price
        await connection.execute(
            """
            insert into trading.cash_ledger_entries (
                entry_id, account_id, currency, entry_type, amount, reference_type, reference_id, occurred_at
            ) values ($1::uuid, $2::uuid, $3, 'FILL', $4, 'FILL', $5, $6)
            on conflict (account_id, reference_type, reference_id, entry_type) do nothing
            """,
            new_uuid7(), account_id, bar.price_currency, cash_delta, fill_id, bar.close_time,
        )
        await connection.execute(
            """
            insert into trading.account_balances (account_id, currency, available_cash, updated_at)
            values ($1::uuid, $2, $3, now())
            on conflict (account_id, currency) do update
                set available_cash = trading.account_balances.available_cash + excluded.available_cash,
                    updated_at = now()
            """,
            account_id, bar.price_currency, cash_delta,
        )
        await connection.execute(
            """
            insert into trading.order_events (order_id, sequence, event_id, event_type, payload, occurred_at)
            values ($1::uuid, $2, $3::uuid, 'order.filled', $4::jsonb, $5)
            on conflict (order_id, sequence) do nothing
            """,
            order_id, sequence, new_uuid7(),
            json.dumps({"fill_id": fill_id, "price": str(price), "quantity": str(quantity), "revision": bar.revision}),
            bar.close_time,
        )
        await connection.execute(
            """
            insert into core.audit_events (audit_id, tenant_id, aggregate_type, aggregate_id, event_type, payload)
            values ($1::uuid, $2::uuid, 'order', $3, 'order.filled', $4::jsonb)
            """,
            new_uuid7(), LOCAL_TENANT_ID, order_id,
            json.dumps({"fill_id": fill_id, "market_revision": bar.revision}),
        )
        event = EventEnvelope.create(
            "trading.order.changed.v1",
            {"order_id": order_id, "sequence": sequence, "status": "FILLED"},
            dedup_key=f"{order_id}:{sequence}",
            tenant_id=LOCAL_TENANT_ID,
        )
        await self._outbox.append(event, aggregate_type="order", aggregate_id=order_id, connection=connection)

    async def _update_lots(
        self,
        connection: Any,
        account_id: str,
        instrument_id: str,
        side: str,
        quantity: Decimal,
        price: Decimal,
        fill_id: str,
        bar: CanonicalMarketBar,
    ) -> None:
        remaining = quantity
        opposite = "SELL" if side == "BUY" else "BUY"
        lots = await connection.fetch(
            """
            select lot_id, remaining_quantity from trading.position_lots
             where account_id = $1::uuid and instrument_id = $2 and side = $3 and remaining_quantity > 0
             order by opened_at, lot_id for update
            """,
            account_id, instrument_id, opposite,
        )
        for lot in lots:
            if remaining <= 0:
                break
            consumed = min(remaining, Decimal(str(lot["remaining_quantity"])))
            left = Decimal(str(lot["remaining_quantity"])) - consumed
            await connection.execute(
                """
                update trading.position_lots set remaining_quantity = $2::numeric,
                    closed_at = case when $2::numeric = 0 then $3::timestamptz else null end
                 where lot_id = $1::uuid
                """,
                lot["lot_id"], left, bar.close_time,
            )
            remaining -= consumed
        if remaining > 0:
            await connection.execute(
                """
                insert into trading.position_lots (
                    lot_id, account_id, instrument_id, open_fill_id, remaining_quantity, open_price, opened_at, side
                ) values ($1::uuid, $2::uuid, $3, $4::uuid, $5, $6, $7, $8)
                """,
                new_uuid7(), account_id, instrument_id, fill_id, remaining, price, bar.close_time, side,
            )

    @staticmethod
    def _next_average(
        previous_quantity: Decimal,
        previous_average: Decimal | None,
        signed_quantity: Decimal,
        price: Decimal,
    ) -> Decimal | None:
        next_quantity = previous_quantity + signed_quantity
        if next_quantity == 0:
            return None
        if previous_quantity == 0 or (previous_quantity > 0) != (signed_quantity > 0):
            return previous_average if previous_quantity != 0 and abs(signed_quantity) <= abs(previous_quantity) else price
        return ((previous_average or price) * abs(previous_quantity) + price * abs(signed_quantity)) / abs(next_quantity)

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

                self._pool = await asyncpg.create_pool(self._database_url, min_size=1, max_size=3)
        return self._pool
