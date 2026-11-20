"""Single transactional acceptance path for explicitly versioned Paper orders."""
from dataclasses import replace
from decimal import Decimal
import json
from zoneinfo import ZoneInfo

from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID,PostgresOutboxRepository
from platforms.shared.kernel.errors import TradingBrokerNotAvailableError,TradingOrderValidationError
from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.kernel.ids import new_uuid7
from platforms.trading_hub.adapters.brokers.paper.order_records import intent_from_record
from platforms.trading_hub.application.paper_execution_context import decoded,freeze_paper_context,bind_paper_scope
from platforms.trading_hub.application.paper_order_validation import validate_paper_order
from platforms.trading_hub.application.paper_ledger import PostgresPaperLedger
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig,PAPER_STORAGE_BROKER_ID,execution_hash
from platforms.trading_hub.domain.models import BrokerOrder,OrderStatus
from platforms.trading_hub.domain.order_identity import ORDER_REQUEST_VERSION,OrderIdentityConflict,client_key,order_request_hash

PAPER_ACCOUNT_ID='00000000-0000-0000-0000-000000000010'


class PaperOrderWriter:
    def __init__(self,database_url):
        self.outbox=PostgresOutboxRepository(database_url)
        self.ledger=PostgresPaperLedger(database_url)

    async def close(self):
        await self.outbox.close()
        await self.ledger.close()

    async def accept(self,connection,intent,*,account_id=PAPER_ACCOUNT_ID,source_type='MANUAL',source_id=None,frozen=None,correlation_id=None):
        if not connection.is_in_transaction():
            raise ValueError('Paper acceptance requires an active transaction')
        key=client_key(intent.client_order_id or new_uuid7())
        intent=replace(intent,client_order_id=key)
        identity=order_request_hash(intent,source_type=source_type,source_id=source_id)
        bundle_request=frozen.get('workflow_bundle_request') if frozen else None
        pa_request=frozen.get('pa_order_request') if frozen else None
        # Resolve the policy advisory lock before account/key locks. Protection
        # inherits its origin's policy; the matcher already rechecks PAPER use.
        if pa_request:
            from platforms.workflow_hub.application.pa_order_context import freeze_pa_order
            frozen=await freeze_pa_order(connection,intent,account_id=account_id,source_type=source_type,source_id=source_id,request=pa_request)
        elif bundle_request:
            from platforms.workflow_hub.application.paper_order_context import freeze_bundle_order
            frozen=await freeze_bundle_order(connection,intent,account_id=account_id,source_type=source_type,
                source_id=source_id,request=bundle_request,ledger=self.ledger)
        elif source_type=='QUANT_STRATEGY':
            raise ValueError('Workflow Paper orders require a previously accepted target')
        elif frozen is None:
            if source_type=='PROTECTION':
                raise ValueError('Protection requires its original execution policy')
            frozen=await freeze_paper_context(connection,account_id,intent)
        elif source_type!='PROTECTION' or not frozen['context'].get('protection'):
            raise ValueError('Inherited execution context is reserved for protective exits')
        account=await connection.fetchrow("select state,base_currency from trading.accounts where account_id=$1::uuid and tenant_id=$2::uuid for update",account_id,LOCAL_TENANT_ID)
        if account is None or account['state']!='ACTIVE' or account['base_currency']!='CNY':
            raise TradingBrokerNotAvailableError('Paper account is not active in CNY')
        if not bundle_request and not pa_request and source_type!='PROTECTION':
            frozen=await freeze_paper_context(connection,account_id,intent)
        await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))',f'paper-order:{LOCAL_TENANT_ID}:{account_id}:{key}')
        previous=await connection.fetchrow("""select o.order_id,o.status,o.submitted_at,o.broker_order_id,i.* from trading.orders o
            join trading.order_intents i using(order_intent_id) where i.account_id=$1::uuid and i.client_order_id=$2 and i.tenant_id=$3::uuid""",account_id,key,LOCAL_TENANT_ID)
        if previous:
            original=order_request_hash(intent_from_record(previous),source_type=previous['source_type'],source_id=previous['source_id'])
            if (original!=identity or previous['request_hash']!=identity or previous['request_hash_version']!=ORDER_REQUEST_VERSION):
                raise OrderIdentityConflict('Paper order key belongs to a different request')
            return self.receipt(previous)
        if bundle_request:
            frozen=await freeze_bundle_order(connection,intent,account_id=account_id,source_type=source_type,
                source_id=source_id,request=bundle_request,ledger=self.ledger,verify_quantity=True)
        config=ExecutionConfig.model_validate(frozen['configuration'])
        if execution_hash(config.model_dump(mode='json'))!=frozen['configuration_hash'] or execution_hash(frozen['context'])!=frozen['context_hash']:
            raise ValueError('Paper frozen acceptance inputs changed')
        validate_paper_order(intent,config)
        now=await connection.fetchval('select clock_timestamp()')
        if intent.quote.observed_at>now:
            raise TradingOrderValidationError('Paper quote has a future observation time')
        if await connection.fetchval("""select exists(select 1 from trading.orders o join trading.order_intents i using(order_intent_id)
            where i.account_id=$1::uuid and o.broker_id='paper_simulator' and o.status in ('ACCEPTED','PARTIALLY_FILLED'))""",account_id):
            raise TradingOrderValidationError('Cancel or reconcile historical unversioned orders before accepting new Paper orders')
        await bind_paper_scope(connection,account_id,frozen)
        await self.ledger.load_account(connection,account_id,intent.instrument_id,now.astimezone(ZoneInfo('Asia/Shanghai')).date().isoformat(),config)
        intent_id,order_id=new_uuid7(),new_uuid7()
        await connection.execute("""insert into trading.order_intents(order_intent_id,tenant_id,account_id,client_order_id,
            source_type,source_id,instrument_id,side,order_type,quantity,limit_price,stop_loss_price,take_profit_price,
            time_in_force,quote_snapshot,state,request_hash,request_hash_version,execution_profile_revision,
            execution_config,execution_config_hash,execution_context,execution_context_hash,data_profile_id)
            values($1::uuid,$2::uuid,$3::uuid,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15::jsonb,'ACCEPTED',
                $16,$17,$18,$19::jsonb,$20,$21::jsonb,$22,$23::uuid)""",intent_id,LOCAL_TENANT_ID,account_id,key,
            source_type,source_id,intent.instrument_id,intent.side.value,intent.order_type.value,intent.quantity,
            intent.limit_price,intent.stop_loss_price,intent.take_profit_price,intent.time_in_force.value,json.dumps(intent.quote.to_dict()),
            identity,ORDER_REQUEST_VERSION,frozen['revision'],json.dumps(frozen['configuration']),frozen['configuration_hash'],
            json.dumps(frozen['context']),frozen['context_hash'],frozen['context']['data_use']['data_profile_id'])
        storage_broker=frozen['storage_broker'] if bundle_request else PAPER_STORAGE_BROKER_ID
        await connection.execute("insert into trading.orders(order_id,order_intent_id,broker_id,status,submitted_at) values($1::uuid,$2::uuid,$3,'ACCEPTED',$4)",order_id,intent_id,storage_broker,now)
        payload={'client_order_id':key,'quote':intent.quote.to_dict(),'execution_config_hash':frozen['configuration_hash'],
            'execution_context_hash':frozen['context_hash'],'source_type':source_type,'source_id':source_id}
        await connection.execute("insert into trading.order_events(order_id,sequence,event_id,event_type,payload) values($1::uuid,1,$2::uuid,'order.accepted',$3::jsonb)",order_id,new_uuid7(),json.dumps(payload))
        await connection.execute("insert into core.audit_events(audit_id,tenant_id,aggregate_type,aggregate_id,event_type,payload) values($1::uuid,$2::uuid,'order',$3,'order.accepted',$4::jsonb)",new_uuid7(),LOCAL_TENANT_ID,order_id,json.dumps(payload))
        await self.outbox.append(EventEnvelope.create('trading.order.changed.v1',{'order_id':order_id,'sequence':1,'status':'ACCEPTED'},
            dedup_key=f'{order_id}:1',tenant_id=LOCAL_TENANT_ID,correlation_id=correlation_id,
            causation_id=source_id if source_type in {'STRATEGY','QUANT_STRATEGY'} else None),aggregate_type='order',aggregate_id=order_id,connection=connection)
        return BrokerOrder(order_id,'paper_simulator',OrderStatus.ACCEPTED,intent,now,None,
            'Paper 委托已冻结交易规则，等待下一根可成交日线。',Decimal(0),Decimal(0),config.version,source_type,source_id)

    @staticmethod
    def receipt(row,*,message='Paper 原始持久化收据'):
        row=dict(row)
        config=decoded(row.get('execution_config'))
        return BrokerOrder(str(row['order_id']),'paper_simulator',OrderStatus(row['status']),intent_from_record(row),
            row['submitted_at'],row['broker_order_id'],message,row.get('filled_quantity'),row.get('total_fees'),
            config.get('version') if config else None,row['source_type'],row['source_id'])
