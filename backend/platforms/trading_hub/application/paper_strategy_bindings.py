"""Explicit revision/snapshot approval before any automatic Paper execution."""
import asyncio
from datetime import datetime
from decimal import Decimal
import json
from uuid import UUID
from zoneinfo import ZoneInfo

from platforms.data_hub.application.data_policy import resolve_profile
from platforms.data_hub.domain.data_use import DataUse,require_data_use
from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.errors import DataHubError
from platforms.shared.kernel.ids import new_uuid7
from platforms.strategy_hub.domain.factor_references import factor_references
from platforms.strategy_hub.domain.python_dsl import validate_python_strategy
from platforms.strategy_hub.application.authoring_service import _revision_hash
from platforms.trading_hub.application.paper_execution_context import decoded,freeze_paper_context,bind_paper_scope
from platforms.trading_hub.application.paper_order_writer import PAPER_ACCOUNT_ID
from platforms.trading_hub.application.paper_ledger import PostgresPaperLedger
from platforms.trading_hub.application.paper_order_validation import validate_paper_order
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig,execution_hash
from platforms.trading_hub.domain.models import OrderIntent,OrderSide,OrderType,QuoteSnapshot,TimeInForce
from platforms.trading_hub.adapters.paper_signal_queries import PaperSignalQueries


class PaperBindingConflict(DataHubError):
    code='PAPER_BINDING_CONFLICT'
    status_code=409


class PaperRoutingDisabled(DataHubError):
    code='PAPER_ROUTING_DISABLED'
    status_code=503


class PaperBindingNotFound(DataHubError):
    code='PAPER_BINDING_NOT_FOUND'
    status_code=404


class PaperStrategyBindings:
    def __init__(self,database_url,*,authoring,snapshots,factor_library=None,enabled=False):
        self.database_url,self.authoring,self.snapshots=database_url,authoring,snapshots
        self.factor_library,self.enabled=factor_library,enabled
        self._pool=None;self._guard=asyncio.Lock()
        self.signals=PaperSignalQueries(self.pool)

    async def pool(self):
        if self._pool is None:
            async with self._guard:
                if self._pool is None:
                    import asyncpg
                    self._pool=await asyncpg.create_pool(self.database_url,min_size=1,max_size=3,timeout=5,command_timeout=5,
                        server_settings={'statement_timeout':'5000','idle_in_transaction_session_timeout':'15000'})
        return self._pool

    async def close(self):
        if self._pool is not None:
            await self._pool.close();self._pool=None

    def require_enabled(self):
        if not self.enabled:
            raise PaperRoutingDisabled('Automatic Paper routing requires an explicitly enabled PostgreSQL runtime')

    @staticmethod
    def identity(payload,key):
        if not isinstance(key,str) or not 8<=len(key)<=120 or not key.strip() or '\0' in key:
            raise PaperBindingConflict('A stable command key is required')
        return execution_hash(payload)

    async def prior(self,connection,key,identity):
        row=await connection.fetchrow('select * from strategy.paper_route_commands where tenant_id=$1::uuid and request_key=$2',LOCAL_TENANT_ID,key)
        if row:
            if row['request_hash']!=identity:
                raise PaperBindingConflict('Paper route key belongs to different parameters')
            return decoded(row['response_json'])

    async def command_lock(self,connection,key):
        await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))',f'paper-route-command:{LOCAL_TENANT_ID}:{key}')

    async def remember(self,connection,key,identity,response):
        await connection.execute('insert into strategy.paper_route_commands(tenant_id,request_key,request_hash,response_json) values($1::uuid,$2,$3,$4::jsonb)',
            LOCAL_TENANT_ID,key,identity,json.dumps(response))
        await connection.execute("""insert into core.audit_events(audit_id,tenant_id,aggregate_type,aggregate_id,event_type,payload)
            values($1::uuid,$2::uuid,'paper_binding',$3,'paper.binding.command',$4::jsonb)""",new_uuid7(),LOCAL_TENANT_ID,
            response['binding']['binding_id'],json.dumps({'request_hash':identity,'state':response['binding']['state']}))

    async def prepare_approval(self,strategy_id,revision,seed_snapshot_id):
        strategy=await self.authoring.get(strategy_id)
        published=next((row for row in strategy['revisions'] if row['revision']==revision and row['state']=='PUBLISHED'),None) if strategy else None
        if not published or strategy['state']!='ACTIVE' or published['compiler_version']!='python_strategy.v3':
            raise PaperBindingConflict('An active published current-compiler strategy revision is required')
        definition=published['canonical_definition'];scope=definition['scope']
        snapshot,rows=await self.snapshots.read_rows(seed_snapshot_id,DataUse.PAPER)
        proof=snapshot['provenance'];provider=proof['provider_id']
        if (scope['asset_class']!='EQUITY' or scope['timeframe']!='1d' or len(scope['instrument_ids'])!=1
                or scope['instrument_ids']!=[snapshot['members'][0]['instrument_id']] or len(snapshot['members'])!=1
                or scope['data_profile_id']!=proof['data_use']['data_profile_id']
                or definition['portfolio']['allow_short'] or not 0<Decimal(str(definition['portfolio']['target_exposure']))<=1
                or not 1<=len(rows)<=10000 or len(proof['source_versions'])!=1
                or proof['adjustment']!='RAW' or proof['price_currency']!=['CNY'] or proof['price_basis']!=['LAST'] or proof['volume_unit']!=['SHARE']
                or any(not row['is_closed'] or row['quality_status']!='AVAILABLE' for row in rows)):
            raise PaperBindingConflict('Paper routing requires one matching normal daily cash-equity scope and verified seed history')
        frozen=definition.get('runtime_contract',{}).get('factor_references',{})
        compiled=validate_python_strategy(published['source_text'])
        canonical=json.loads(json.dumps(compiled.canonical_definition)) if compiled.valid else None
        if canonical is not None and frozen:
            canonical['runtime_contract']['factor_references']=frozen
        if (not compiled.valid or compiled.validation_hash!=published['validation_hash'] or canonical!=definition
                or _revision_hash(strategy_id,revision,published['validation_hash'],frozen)!=published['revision_hash']):
            raise PaperBindingConflict('Published strategy identity differs from its compiled source and factor evidence')
        references=factor_references(definition)
        if set(frozen)!=set(references):
            raise PaperBindingConflict('Published factor evidence is incomplete')
        for alias,reference in sorted(references.items()):
            if self.factor_library is None:
                raise PaperBindingConflict('Published factors require the persistent library')
            result=await self.factor_library.evaluate(reference['factor_id'],reference['revision'],snapshot_id=seed_snapshot_id)
            if result['reference']!=frozen[alias]:
                raise PaperBindingConflict('Published factor proof changed')
        bar=rows[-1]
        quote=QuoteSnapshot(provider,scope['instrument_ids'][0],CanonicalTimeframe.D1,Decimal(bar['close']),datetime.fromisoformat(bar['close_time']),execution_hash(bar))
        probe=OrderIntent(quote.instrument_id,AssetClass.EQUITY,OrderSide.BUY,OrderType.MARKET,Decimal(100),None,None,None,TimeInForce.DAY,quote)
        return {'published':published,'definition':definition,'snapshot':snapshot,'proof':proof,'provider':provider,'rows':rows,
            'quote':quote,'probe':probe,'factor_proofs':frozen}

    async def enable(self,strategy_id,revision,seed_snapshot_id,*,key):
        strategy_id,seed_snapshot_id=str(UUID(str(strategy_id))),str(UUID(str(seed_snapshot_id)))
        if type(revision) is not int or not 1<=revision<=1000000:
            raise PaperBindingConflict('An explicit positive strategy revision is required')
        identity=self.identity({'action':'ENABLE','strategy_id':strategy_id,'revision':revision,'seed_snapshot_id':seed_snapshot_id},key)
        pool=await self.pool()
        async with pool.acquire() as connection:
            previous=await self.prior(connection,key,identity)
            if previous:return previous
        self.require_enabled()
        prepared=await self.prepare_approval(strategy_id,revision,seed_snapshot_id)
        published,definition,snapshot,proof,provider,quote,probe,frozen=(prepared[name] for name in
            ('published','definition','snapshot','proof','provider','quote','probe','factor_proofs'))
        async with pool.acquire() as connection:
            async with connection.transaction():
                context=await freeze_paper_context(connection,PAPER_ACCOUNT_ID,probe)
                await connection.fetchrow('select account_id from trading.accounts where account_id=$1::uuid and tenant_id=$2::uuid for update',PAPER_ACCOUNT_ID,LOCAL_TENANT_ID)
                # Re-resolve after waiting; do not authorize against a pre-lock clock.
                context=await freeze_paper_context(connection,PAPER_ACCOUNT_ID,probe)
                require_data_use(provider,DataUse.FACTOR,profile=await resolve_profile(connection,provider,'EQUITY'),frozen=proof['data_use'])
                await self.command_lock(connection,key)
                previous=await self.prior(connection,key,identity)
                if previous:return previous
                current=await connection.fetchrow("""select s.state,r.state as revision_state,r.revision_hash,r.canonical_definition
                    from strategy.strategies s join strategy.user_strategy_revisions r using(strategy_id)
                    where s.tenant_id=$1::uuid and s.strategy_id=$2::uuid and r.revision=$3 for update of s,r""",LOCAL_TENANT_ID,strategy_id,revision)
                if (not current or current['state']!='ACTIVE' or current['revision_state']!='PUBLISHED'
                        or current['revision_hash']!=published['revision_hash'] or decoded(current['canonical_definition'])!=definition):
                    raise PaperBindingConflict('Strategy changed while the binding was being approved')
                await self.account_ready(connection,prepared,context)
                active=await connection.fetchrow("""select binding_id from strategy.paper_execution_bindings where account_id=$1::uuid
                    and state='ACTIVE'""",PAPER_ACCOUNT_ID)
                existing=await connection.fetchrow('select * from strategy.paper_execution_bindings where tenant_id=$1::uuid and strategy_id=$2::uuid and strategy_revision=$3',LOCAL_TENANT_ID,strategy_id,revision)
                if active or existing:
                    raise PaperBindingConflict('Pause the existing active binding; use its explicit state command to resume a fixed binding')
                await bind_paper_scope(connection,PAPER_ACCOUNT_ID,context)
                route=await connection.fetchrow("""insert into strategy.user_strategy_execution_bindings(binding_id,strategy_id,strategy_revision,
                    channel,connection_id,account_binding_id,state,route_preview,approved_at)
                    values($1::uuid,$2::uuid,$3,'PAPER','paper_local','paper_default','VALID',$4::jsonb,clock_timestamp())
                    on conflict(strategy_id,strategy_revision,channel) do update set connection_id='paper_local',account_binding_id='paper_default',
                    state='VALID',route_preview=excluded.route_preview,approved_at=clock_timestamp(),updated_at=clock_timestamp() returning binding_id""",
                    new_uuid7(),strategy_id,revision,json.dumps({'valid':True,'channel':'PAPER','automatic_opt_in':True}))
                row=await connection.fetchrow("""insert into strategy.paper_execution_bindings(binding_id,tenant_id,route_binding_id,strategy_id,
                    strategy_revision,revision_hash,definition_hash,account_id,provider_id,instrument_id,timeframe,seed_snapshot_id,
                    seed_snapshot_hash,source_proof,factor_proofs,state) values($1::uuid,$2::uuid,$3::uuid,$4::uuid,$5,$6,$7,$8::uuid,$9,$10,'1d',
                    $11::uuid,$12,$13::jsonb,$14::jsonb,'ACTIVE') returning *""",new_uuid7(),LOCAL_TENANT_ID,str(route['binding_id']),strategy_id,revision,
                    published['revision_hash'],execution_hash(definition),PAPER_ACCOUNT_ID,provider,quote.instrument_id,seed_snapshot_id,snapshot['snapshot_hash'],json.dumps(proof),json.dumps(frozen))
                response={'binding':self.public(row)}
                await self.remember(connection,key,identity,response)
                return response

    async def set_state(self,binding_id,state,*,key):
        binding_id=str(UUID(str(binding_id)))
        if state not in {'ACTIVE','PAUSED'}:raise PaperBindingConflict('Use ACTIVE or PAUSED')
        identity=self.identity({'action':'STATE','binding_id':binding_id,'state':state},key)
        pool=await self.pool()
        async with pool.acquire() as connection:
            previous=await self.prior(connection,key,identity)
            if previous:return previous
            original=await connection.fetchrow('select * from strategy.paper_execution_bindings where binding_id=$1::uuid and tenant_id=$2::uuid',binding_id,LOCAL_TENANT_ID)
        if not original:raise PaperBindingConflict('Paper execution binding was not found')
        prepared=None
        if state=='ACTIVE':
            self.require_enabled()
            prepared=await self.prepare_approval(str(original['strategy_id']),original['strategy_revision'],str(original['seed_snapshot_id']))
        async with (await self.pool()).acquire() as connection:
            async with connection.transaction():
                if prepared:
                    await freeze_paper_context(connection,PAPER_ACCOUNT_ID,prepared['probe'])
                # All binding mutation serializes behind its account, including pause.
                await connection.fetchrow('select account_id from trading.accounts where account_id=$1::uuid and tenant_id=$2::uuid for update',PAPER_ACCOUNT_ID,LOCAL_TENANT_ID)
                await self.command_lock(connection,key)
                previous=await self.prior(connection,key,identity)
                if previous:return previous
                row=await connection.fetchrow('select * from strategy.paper_execution_bindings where binding_id=$1::uuid and tenant_id=$2::uuid for update',binding_id,LOCAL_TENANT_ID)
                if not row:raise PaperBindingConflict('Paper execution binding was not found')
                if state=='ACTIVE':
                    context=await freeze_paper_context(connection,PAPER_ACCOUNT_ID,prepared['probe'])
                    await self.account_ready(connection,prepared,context)
                    profile=await resolve_profile(connection,row['provider_id'],'EQUITY')
                    require_data_use(row['provider_id'],DataUse.FACTOR,profile=profile,frozen=prepared['proof']['data_use'])
                    current=await connection.fetchrow("""select s.state,r.state as revision_state,r.revision_hash,r.canonical_definition
                        from strategy.strategies s join strategy.user_strategy_revisions r using(strategy_id)
                        where s.tenant_id=$1::uuid and s.strategy_id=$2::uuid and r.revision=$3 for update of s,r""",LOCAL_TENANT_ID,str(row['strategy_id']),row['strategy_revision'])
                    account_state=await connection.fetchval('select state from trading.accounts where account_id=$1::uuid',PAPER_ACCOUNT_ID)
                    route_valid=await connection.fetchval("""select exists(select 1 from strategy.user_strategy_execution_bindings b
                        join trading.broker_connections c using(connection_id) join trading.account_bindings a using(connection_id)
                        where b.binding_id=$1::uuid and b.channel='PAPER' and b.state='VALID' and b.connection_id='paper_local'
                        and b.account_binding_id=a.account_binding_id and a.account_binding_id='paper_default' and a.state='ENABLED'
                        and a.account_ref='local-paper' and c.state='ENABLED' and c.execution_mode='PAPER' and c.broker_id='paper_simulator')""",str(row['route_binding_id']))
                    if (account_state!='ACTIVE' or not route_valid or not current or current['state']!='ACTIVE' or current['revision_state']!='PUBLISHED'
                            or current['revision_hash']!=row['revision_hash'] or execution_hash(decoded(current['canonical_definition']))!=row['definition_hash']
                            or prepared['snapshot']['snapshot_hash']!=row['seed_snapshot_hash']):
                        raise PaperBindingConflict('Current account, strategy, route or immutable seed no longer permits activation')
                    active=await connection.fetchval("""select exists(select 1 from strategy.paper_execution_bindings where account_id=$1::uuid
                        and state='ACTIVE' and binding_id<>$2::uuid)""",str(row['account_id']),binding_id)
                    if active:raise PaperBindingConflict('Another binding already controls this account/instrument')
                # Repeating ACTIVE without a state change must not move the activation cursor.
                row=await connection.fetchrow("""update strategy.paper_execution_bindings set state=$2,
                    effective_from=case when $2='ACTIVE' and state<>'ACTIVE' then clock_timestamp() else effective_from end,
                    updated_at=clock_timestamp() where binding_id=$1::uuid returning *""",binding_id,state)
                response={'binding':self.public(row)}
                await self.remember(connection,key,identity,response)
                return response

    async def list(self,*,offset=0,limit=20):
        if type(offset) is not int or type(limit) is not int or not 0<=offset<=1000000 or not 1<=limit<=100:
            raise PaperBindingConflict('Invalid binding pagination')
        pool=await self.pool()
        rows=await pool.fetch('select b.*,s.name as strategy_name from strategy.paper_execution_bindings b join strategy.strategies s using(strategy_id) where b.tenant_id=$1::uuid order by b.created_at desc,b.binding_id limit $2 offset $3',LOCAL_TENANT_ID,limit,offset)
        total=await pool.fetchval('select count(*) from strategy.paper_execution_bindings where tenant_id=$1::uuid',LOCAL_TENANT_ID)
        return {'enabled':self.enabled,'bindings':[{**self.public(row),'strategy_name':row['strategy_name']} for row in rows],'total':total,'offset':offset,'limit':limit}

    async def get(self,binding_id):
        row=await (await self.pool()).fetchrow('select b.*,s.name as strategy_name from strategy.paper_execution_bindings b join strategy.strategies s using(strategy_id) where b.tenant_id=$1::uuid and b.binding_id=$2::uuid',LOCAL_TENANT_ID,str(UUID(binding_id)))
        if not row:raise PaperBindingNotFound('Paper execution binding was not found')
        return {**self.public(row),'strategy_name':row['strategy_name']}

    async def account_ready(self,connection,prepared,context):
        account=await connection.fetchrow("""select a.state,a.base_currency,c.state as connection_state,c.execution_mode,c.broker_id,
            b.state as binding_state,b.account_ref from trading.accounts a cross join trading.broker_connections c
            join trading.account_bindings b using(connection_id) where a.account_id=$1::uuid and a.tenant_id=$2::uuid
            and c.connection_id='paper_local' and b.account_binding_id='paper_default'""",PAPER_ACCOUNT_ID,LOCAL_TENANT_ID)
        if (not account or account['state']!='ACTIVE' or account['base_currency']!='CNY'
                or account['connection_state']!='ENABLED' or account['binding_state']!='ENABLED'
                or account['execution_mode']!='PAPER' or account['broker_id']!='paper_simulator' or account['account_ref']!='local-paper'):
            raise PaperBindingConflict('The registered local Paper connection/account is unavailable')
        probe=prepared['probe'];quote=prepared['quote'];calendar=prepared['proof'].get('calendar',{})
        if any(calendar.get(left)!=context['context'][right] for left,right in (
                ('market_calendar_id','calendar_id'),('version','calendar_version'),('timezone','calendar_timezone'),('spec_version','spec_version'))):
            raise PaperBindingConflict('Seed calendar/specification differs from the registered execution scope')
        now=await connection.fetchval('select clock_timestamp()')
        if quote.observed_at>now:
            raise PaperBindingConflict('Seed history cannot contain future closed bars')
        rows=prepared['rows']
        sessions=await connection.fetchval("""select count(*) from unnest($3::timestamptz[],$4::timestamptz[]) b(open_at,close_at)
            join market.market_calendar_sessions s on s.calendar_id=$1 and s.calendar_version=$2 and s.is_trading_day
            and s.open_at=b.open_at and s.close_at=b.close_at""",context['context']['calendar_id'],context['context']['calendar_version'],
            [datetime.fromisoformat(row['open_time']) for row in rows],[datetime.fromisoformat(row['close_time']) for row in rows])
        if sessions!=len(rows):
            raise PaperBindingConflict('Every seed bar must match its registered trading session')
        if await connection.fetchval("""select exists(select 1 from trading.positions where account_id=$1::uuid and instrument_id<>$2 and net_quantity<>0)
            or exists(select 1 from trading.orders o join trading.order_intents i using(order_intent_id)
            where i.account_id=$1::uuid and (i.instrument_id<>$2 or o.broker_id='paper_simulator') and o.status in ('ACCEPTED','PARTIALLY_FILLED'))""",PAPER_ACCOUNT_ID,quote.instrument_id):
            raise PaperBindingConflict('Reconcile historical orders and dedicate this automatic account to one instrument')
        configuration=ExecutionConfig.model_validate(context['configuration'])
        validate_paper_order(probe,configuration)
        await PostgresPaperLedger(self.database_url).load_account(connection,PAPER_ACCOUNT_ID,quote.instrument_id,
            now.astimezone(ZoneInfo('Asia/Shanghai')).date().isoformat(),configuration)

    @staticmethod
    def public(row):
        fields=('strategy_revision','revision_hash','definition_hash','provider_id','instrument_id','timeframe','seed_snapshot_hash','history_limit','state')
        result={key:row[key] for key in fields}
        result.update({key:str(row[key]) for key in ('binding_id','strategy_id','account_id','seed_snapshot_id','route_binding_id')})
        result.update({key:row[key].isoformat() for key in ('effective_from','created_at','updated_at')})
        return result
