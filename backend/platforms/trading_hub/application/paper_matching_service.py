"""Ordered daily Paper scheduling over the shared transactional fill ledger."""
import asyncio
from copy import deepcopy
from datetime import date
from decimal import Decimal
import json
import re

from platforms.data_hub.application.data_policy import resolve_profile
from platforms.data_hub.domain.data_use import DataUse,require_data_use
from platforms.data_hub.domain.instrument import AssetClass
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.trading_hub.application.paper_execution_context import decoded,freeze_paper_context,paper_session
from platforms.trading_hub.application.paper_order_writer import PaperOrderWriter,PAPER_ACCOUNT_ID
from platforms.trading_hub.domain.execution import protective_exit
from platforms.trading_hub.domain.execution_contracts import PAPER_STORAGE_BROKER_ID,execution_hash
from platforms.trading_hub.domain.models import OrderIntent,OrderSide,OrderType,QuoteSnapshot,TimeInForce


class PostgresPaperMatchingService:
    def __init__(self,database_url):
        self._database_url=database_url
        self._pool=None
        self._guard=asyncio.Lock()
        self.writer=PaperOrderWriter(database_url)
        self.ledger=self.writer.ledger

    async def match_closed_bar(self,bar,*,connection=None):
        if not bar.is_closed or bar.timeframe.value!='1d' or not re.fullmatch(r'EQUITY:CN\.SSE:(600|601|603|605)\d{3}',bar.instrument_id):
            return 0
        if connection is not None:
            if not connection.is_in_transaction():
                raise ValueError('Paper matching requires an active transaction')
            return await self._match_transaction(connection,bar)
        async with (await self._get_pool()).acquire() as connection:
            async with connection.transaction():
                return await self._match_transaction(connection,bar)

    async def _match_transaction(self,connection,bar):
        profile=await resolve_profile(connection,bar.source.provider_id,'EQUITY')
        require_data_use(bar.source.provider_id,DataUse.PAPER,profile=profile)
        bar_hash=execution_hash(bar.to_dict())
        old=await connection.fetchrow("""select revision,bar_hash from trading.paper_market_bars where provider_id=$1
            and instrument_id=$2 and timeframe=$3 and open_time=$4""",bar.source.provider_id,bar.instrument_id,bar.timeframe.value,bar.open_time)
        if old:
            if old['revision']!=bar.revision or old['bar_hash']!=bar_hash:
                raise ValueError('PAPER_MARKET_BAR_IDENTITY_CONFLICT')
            return 0
        latest=await connection.fetchrow("""select * from trading.paper_market_bars where provider_id=$1 and instrument_id=$2
            and timeframe=$3 order by open_time desc limit 1""",bar.source.provider_id,bar.instrument_id,bar.timeframe.value)
        if latest and latest['open_time']>bar.open_time:
            raise ValueError('PAPER_MARKET_OUT_OF_ORDER')
        context=await connection.fetchval("""select execution_context from trading.order_intents where tenant_id=$1::uuid
            and instrument_id=$2 and execution_context->>'provider_id'=$3 and execution_context->>'timeframe'=$4
            order by created_at desc,order_intent_id desc limit 1""",LOCAL_TENANT_ID,bar.instrument_id,bar.source.provider_id,bar.timeframe.value)
        if context is None:
            # Warm the previous-close cursor before an order exists, using only
            # an explicitly registered supported scope. No quote/order is saved.
            quote=QuoteSnapshot(bar.source.provider_id,bar.instrument_id,bar.timeframe,bar.close,bar.close_time,bar_hash)
            probe=OrderIntent(bar.instrument_id,AssetClass.EQUITY,OrderSide.BUY,OrderType.MARKET,Decimal(100),None,None,None,TimeInForce.DAY,quote)
            context=(await freeze_paper_context(connection,PAPER_ACCOUNT_ID,probe))['context']
        context=decoded(context)
        session=await paper_session(connection,bar,context)
        expected=await connection.fetchval("""select open_at from market.market_calendar_sessions where calendar_id=$1
            and calendar_version=$2 and is_trading_day and trading_date<$3 order by trading_date desc,session_no desc limit 1""",
            context['calendar_id'],context['calendar_version'],date.fromisoformat(session))
        previous_close=None
        if latest and latest['open_time']==expected:
            previous=decoded(latest['bar'])
            if execution_hash(previous)!=latest['bar_hash']:
                raise ValueError('PAPER_PREVIOUS_BAR_HASH_MISMATCH')
            if previous['source']==bar.to_dict()['source']:
                previous_close=previous['close']
        accounts=await connection.fetch("""select distinct i.account_id from trading.order_intents i join trading.orders o using(order_intent_id)
            where i.tenant_id=$1::uuid and i.instrument_id=$2 and o.broker_id=$3
            and i.execution_context->>'provider_id'=$4 and i.execution_context->>'timeframe'=$5
            and (o.status in ('ACCEPTED','PARTIALLY_FILLED') or exists(select 1 from trading.protective_exit_rules r
                where r.origin_order_id=o.order_id and r.state in ('V1_ACTIVE','EXIT_PENDING')))
            order by i.account_id""",LOCAL_TENANT_ID,bar.instrument_id,PAPER_STORAGE_BROKER_ID,bar.source.provider_id,bar.timeframe.value)
        count=0
        for account in accounts:
            account_id=account['account_id']
            # Source-profile authority is already held for this transaction.
            # Native PA acceptance takes that same lock, so its frozen policy
            # set cannot grow while we acquire policies before the account.
            # This also protects the outer _protect -> ordinary-fill path.
            pending=await connection.fetch('''select i.execution_context from trading.order_intents i join trading.orders o using(order_intent_id)
                where i.account_id=$1 and i.source_type='AGENT' and o.status in ('ACCEPTED','PARTIALLY_FILLED') limit 10001''',account_id)
            if len(pending)>10000:raise ValueError('PAPER_MATCHING_ORDER_RESOURCE_LIMIT')
            plans=[decoded(row['execution_context'])['pa_plan']['plan_id'] for row in pending if decoded(row['execution_context']).get('pa_plan')]
            if plans:
                policies=await connection.fetch('select distinct policy_id from pa.approvals where plan_id=any($1::uuid[]) and policy_id is not null order by policy_id',plans)
                for policy in policies:await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','pa-policy:'+str(policy['policy_id']))
            await connection.fetchrow('select account_id from trading.accounts where account_id=$1::uuid and tenant_id=$2::uuid for update',account_id,LOCAL_TENANT_ID)
            fills,protected=await self._protect(connection,account_id,bar,previous_close)
            count+=fills
            orders=await connection.fetch("""select o.order_id from trading.orders o join trading.order_intents i using(order_intent_id)
                where i.account_id=$1::uuid and i.tenant_id=$2::uuid and o.broker_id=$3 and i.instrument_id=$4
                and i.execution_context->>'provider_id'=$5 and i.execution_context->>'timeframe'=$6
                and i.source_type<>'PROTECTION' and o.status in ('ACCEPTED','PARTIALLY_FILLED')
                order by o.submitted_at,o.order_id""",account_id,LOCAL_TENANT_ID,PAPER_STORAGE_BROKER_ID,
                bar.instrument_id,bar.source.provider_id,bar.timeframe.value)
            for order in orders:
                result=await self.ledger.fill_order(connection,str(order['order_id']),bar,previous_close=previous_close,suppress_buy=protected)
                count+=bool(not result['replayed'] and result['receipt'] and result['receipt']['fill_id'])
        await connection.execute("""insert into trading.paper_market_bars(provider_id,instrument_id,timeframe,open_time,close_time,
            trading_session,revision,bar_hash,bar) values($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb)""",bar.source.provider_id,
            bar.instrument_id,bar.timeframe.value,bar.open_time,bar.close_time,date.fromisoformat(session),bar.revision,bar_hash,json.dumps(bar.to_dict()))
        return count

    async def _protect(self,connection,account_id,bar,previous_close):
        rules=await connection.fetch("""select r.* from trading.protective_exit_rules r join trading.orders o on o.order_id=r.origin_order_id
            join trading.order_intents i on i.order_intent_id=o.order_intent_id where r.account_id=$1::uuid and r.instrument_id=$2
            and r.tenant_id=$3::uuid and i.tenant_id=$3::uuid and o.broker_id=$4 and r.state in ('V1_ACTIVE','EXIT_PENDING')
            and r.created_at<=$5 and i.execution_context->>'provider_id'=$6 and i.execution_context->>'timeframe'=$7
            order by r.created_at,r.protective_exit_id for update of r""",account_id,bar.instrument_id,LOCAL_TENANT_ID,
            PAPER_STORAGE_BROKER_ID,bar.open_time,bar.source.provider_id,bar.timeframe.value)
        count=0
        handled=False
        for rule in rules:
            exit_id=rule['exit_order_id']
            if rule['state']=='V1_ACTIVE':
                price,reason=protective_exit(bar=bar.to_dict(),stop_loss=rule['stop_loss_price'],take_profit=rule['take_profit_price'])
                if price is None:
                    continue
                handled=True
                owned=await connection.fetchval("""select coalesce(sum(l.remaining_quantity),0) from trading.position_lots l
                    join trading.fills f on f.fill_id=l.open_fill_id where f.order_id=$1::uuid""",rule['origin_order_id'])
                if not owned:
                    await connection.execute("update trading.protective_exit_rules set state='CANCELLED',remaining_quantity=0 where protective_exit_id=$1::uuid",rule['protective_exit_id'])
                    continue
                origin=await self.ledger.order(connection,str(rule['origin_order_id']),lock=True)
                self.ledger.configuration(origin)
                if origin['status'] in {'ACCEPTED','PARTIALLY_FILLED'}:
                    await self.ledger._change(connection,str(rule['origin_order_id']),'CANCELLED','order.cancelled',{'reason':'PROTECTION_TRIGGERED'},bar.close_time)
                context=deepcopy(decoded(origin['execution_context']))
                context['protection']={'rule_id':str(rule['protective_exit_id']),'origin_order_id':str(rule['origin_order_id']),
                    'trigger_bar_open':bar.open_time.isoformat(),'trigger_price':str(price),'trigger_reason':reason}
                frozen={'revision':origin['execution_profile_revision'],'configuration':decoded(origin['execution_config']),
                    'configuration_hash':origin['execution_config_hash'],'context':context,'context_hash':execution_hash(context)}
                quote=QuoteSnapshot(bar.source.provider_id,bar.instrument_id,bar.timeframe,bar.close,bar.close_time,execution_hash(bar.to_dict()))
                intent=OrderIntent(bar.instrument_id,AssetClass.EQUITY,OrderSide.SELL,OrderType.MARKET,owned,None,None,None,
                    TimeInForce.GTC,quote,'protection:'+str(rule['protective_exit_id']))
                exit_order=await self.writer.accept(connection,intent,account_id=account_id,source_type='PROTECTION',
                    source_id=str(rule['protective_exit_id']),frozen=frozen)
                exit_id=exit_order.order_id
                await connection.execute("""update trading.protective_exit_rules set state='EXIT_PENDING',exit_order_id=$2::uuid,
                    triggered_by=$3 where protective_exit_id=$1::uuid""",rule['protective_exit_id'],exit_id,reason)
            else:
                handled=True
            result=await self.ledger.fill_order(connection,str(exit_id),bar,previous_close=previous_close)
            count+=bool(not result['replayed'] and result['receipt'] and result['receipt']['fill_id'])
        return count,handled

    async def _get_pool(self):
        if self._pool is None:
            async with self._guard:
                if self._pool is None:
                    import asyncpg
                    self._pool=await asyncpg.create_pool(self._database_url,min_size=1,max_size=4,timeout=5,command_timeout=5)
        return self._pool

    async def close(self):
        await self.writer.close()
        if self._pool is not None:
            await self._pool.close()
            self._pool=None
