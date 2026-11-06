"""Persistent public Paper adapter; new orders use the frozen cash-equity model."""
import asyncio
from dataclasses import replace

from platforms.data_hub.domain.instrument import AssetClass
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.errors import TradingOrderValidationError
from platforms.shared.kernel.ids import new_uuid7
from platforms.trading_hub.application.paper_order_writer import PaperOrderWriter,PAPER_ACCOUNT_ID
from platforms.trading_hub.application.paper_execution_context import freeze_paper_context
from platforms.trading_hub.application.paper_order_validation import validate_paper_order
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig,PAPER_STORAGE_BROKER_ID
from platforms.trading_hub.domain.order_identity import ORDER_REQUEST_VERSION,OrderIdentityConflict,client_key,order_request_hash
from platforms.trading_hub.domain.models import BrokerCapability,BrokerStatus,ExecutionMode

ORDER_SELECT="""select o.order_id,o.status,o.submitted_at,o.broker_order_id,i.*,
    (select coalesce(sum(quantity),0) from trading.fills f where f.order_id=o.order_id) as filled_quantity,
    (select coalesce(sum(fee),0) from trading.fills f where f.order_id=o.order_id) as total_fees
    from trading.orders o join trading.order_intents i using(order_intent_id)
    join trading.accounts a using(account_id)"""


class PostgresPaperBroker:
    _broker_id='paper_simulator'

    def __init__(self,database_url):
        self._database_url=database_url
        self._pool=None
        self._guard=asyncio.Lock()
        self._writer=PaperOrderWriter(database_url)

    def capability(self):
        return BrokerCapability(self._broker_id,'本地 Paper Broker',BrokerStatus.ENABLED,ExecutionMode.PAPER,
            frozenset({AssetClass.EQUITY}),True,True,True,True,True,False)

    async def existing(self,intent):
        if intent.client_order_id is None:
            return None
        return await self._existing(await self._get_pool(),intent,client_key(intent.client_order_id),order_request_hash(intent))

    async def _existing(self,connection,intent,key,identity,*,adopt=False):
        record=await connection.fetchrow(ORDER_SELECT+""" where i.account_id=$1::uuid and i.client_order_id=$2
            and i.tenant_id=$3::uuid and a.tenant_id=$3::uuid""",PAPER_ACCOUNT_ID,key,LOCAL_TENANT_ID)
        if record is None:
            return None
        order=self._writer.receipt(record)
        original=order_request_hash(order.intent,source_type=record['source_type'],source_id=record['source_id'])
        if original!=identity or (record['request_hash'] is not None and
                (record['request_hash_version']!=ORDER_REQUEST_VERSION or record['request_hash']!=original)):
            raise OrderIdentityConflict('Idempotency-Key belongs to a different order request or incompatible receipt')
        if adopt and record['request_hash'] is None:
            await connection.execute('update trading.order_intents set request_hash=$2,request_hash_version=$3 where order_intent_id=$1::uuid',
                record['order_intent_id'],identity,ORDER_REQUEST_VERSION)
        return order

    async def submit(self,intent):
        key=client_key(intent.client_order_id or new_uuid7())
        intent=replace(intent,client_order_id=key)
        identity=order_request_hash(intent)
        pool=await self._get_pool()
        # Receipt reads work when quotes, account state or current rights fail.
        # The receipt-only transaction never requests a source/account lock.
        if await self._existing(pool,intent,key,identity) is not None:
            async with pool.acquire() as connection:
                async with connection.transaction():
                    await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))',f'paper-order:{LOCAL_TENANT_ID}:{PAPER_ACCOUNT_ID}:{key}')
                    return await self._existing(connection,intent,key,identity,adopt=True)
        async with pool.acquire() as connection:
            async with connection.transaction():
                return await self._writer.accept(connection,intent)

    async def list_orders(self):
        pool=await self._get_pool()
        rows=await pool.fetch(ORDER_SELECT+""" where o.broker_id=any($1::text[]) and i.account_id=$2::uuid
            and i.tenant_id=$3::uuid and a.tenant_id=$3::uuid order by o.submitted_at desc,o.order_id desc""",
            [self._broker_id,PAPER_STORAGE_BROKER_ID],PAPER_ACCOUNT_ID,LOCAL_TENANT_ID)
        return [self._writer.receipt(row) for row in rows]

    async def preview(self,intent):
        async with (await self._get_pool()).acquire() as connection:
            async with connection.transaction():
                frozen=await freeze_paper_context(connection,PAPER_ACCOUNT_ID,intent)
                config=ExecutionConfig.model_validate(frozen['configuration'])
                validate_paper_order(intent,config)
                account=await connection.fetchrow('select state from trading.accounts where account_id=$1::uuid and tenant_id=$2::uuid for share',PAPER_ACCOUNT_ID,LOCAL_TENANT_ID)
                if account is None or account['state']!='ACTIVE':
                    raise TradingOrderValidationError('Paper account is not active')
                scope=await connection.fetchrow('select * from trading.paper_execution_scopes where account_id=$1::uuid and instrument_id=$2',PAPER_ACCOUNT_ID,intent.instrument_id)
                if scope and any(scope[key]!=frozen['context'][key] for key in ('provider_id','timeframe','calendar_id','calendar_version')):
                    raise TradingOrderValidationError('Paper scope differs from the account binding')
                return frozen['configuration']

    async def cancel(self,order_id):
        pool=await self._get_pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                await connection.fetchrow('select account_id from trading.accounts where account_id=$1::uuid and tenant_id=$2::uuid for update',PAPER_ACCOUNT_ID,LOCAL_TENANT_ID)
                row=await connection.fetchrow(ORDER_SELECT+""" where o.order_id=$1::uuid and i.account_id=$2::uuid
                    and i.tenant_id=$3::uuid and a.tenant_id=$3::uuid for update of o,i""",order_id,PAPER_ACCOUNT_ID,LOCAL_TENANT_ID)
                if row is None:
                    raise TradingOrderValidationError('Paper order is not visible in this account')
                if row['status'] in {'ACCEPTED','PARTIALLY_FILLED'}:
                    if row['source_type']=='PROTECTION':
                        raise TradingOrderValidationError('A managed protective exit remains active until its owned position closes')
                    await self._writer.ledger._change(connection,order_id,'CANCELLED','order.cancelled',
                        {'reason':'USER_CANCELLED'},await connection.fetchval('select clock_timestamp()'))
                current=await connection.fetchrow(ORDER_SELECT+' where o.order_id=$1::uuid',order_id)
                return self._writer.receipt(current)

    async def close(self):
        await self._writer.close()
        if self._pool is not None:
            await self._pool.close()
            self._pool=None

    async def _get_pool(self):
        if self._pool is None:
            async with self._guard:
                if self._pool is None:
                    import asyncpg
                    self._pool=await asyncpg.create_pool(self._database_url,min_size=1,max_size=4,timeout=5,command_timeout=5)
        return self._pool
