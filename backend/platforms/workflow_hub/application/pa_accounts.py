"""Create a fresh dedicated PA Paper account; never take over another manager."""
import json
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7
from platforms.trading_hub.domain.execution_contracts import paper_execution_config

async def provision(repo,instrument_id,key):
    if not 8<=len(key)<=160:raise ValueError('PA_IDEMPOTENCY_KEY_REQUIRED')
    from platforms.workflow_hub.application.pa_inputs import PAStart
    PAStart(account_id='00000000-0000-0000-0000-000000000010',instrument_id=instrument_id,objective='专属模拟账户')
    body={'instrument_id':instrument_id,'provider_id':'parquet_replay','environment':'PAPER'};checksum=canonical_hash(body)
    async with (await repo.pool()).acquire() as c,c.transaction():
        await c.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','pa-provision:'+key)
        old=await c.fetchrow('select * from pa.provisioning where tenant_id=$1::uuid and idempotency_key=$2',LOCAL_TENANT_ID,key)
        if old:
            if old['request_hash']!=checksum:raise ValueError('PA_PROVISION_KEY_CONFLICT')
            return str(old['account_id'])
        if await c.fetchval('select count(*) from pa.account_bindings where tenant_id=$1::uuid',LOCAL_TENANT_ID)>=10:raise ValueError('PA_ACCOUNT_CAPACITY')
        configuration=paper_execution_config();config=configuration.model_dump(mode='json');identifier=new_uuid7()
        created=await c.execute('''insert into trading.accounts(account_id,tenant_id,principal_id,broker_id,account_label,base_currency,state)
            select $1::uuid,a.tenant_id,a.principal_id,'paper_simulator','模拟数据 · PA 专属账户 '||$1,'CNY','ACTIVE' from trading.accounts a
            join trading.broker_definitions d using(broker_id) where a.account_id='00000000-0000-0000-0000-000000000010'
            and a.tenant_id=$2::uuid and a.state='ACTIVE' and d.state='ENABLED' and d.execution_mode='PAPER' ''',identifier,LOCAL_TENANT_ID)
        if created!='INSERT 0 1':raise ValueError('PA_OWNED_PRINCIPAL_REQUIRED')
        await c.execute("insert into trading.account_balances(account_id,currency,available_cash,reserved_cash) values($1::uuid,'CNY',$2,0)",identifier,configuration.initial_cash)
        await c.execute("insert into trading.cash_ledger_entries(entry_id,account_id,currency,entry_type,amount,reference_type,reference_id,occurred_at) values($1::uuid,$2::uuid,'CNY','OPENING_BALANCE',$3,'ACCOUNT_OPENING',$4,clock_timestamp())",new_uuid7(),identifier,configuration.initial_cash,identifier)
        await c.execute("insert into trading.paper_execution_profiles(account_id,revision,rules,state) values($1::uuid,1,$2::jsonb,'ACTIVE')",identifier,json.dumps(config))
        await c.execute('insert into pa.account_bindings(account_id,tenant_id,instrument_id,provider_id) values($1::uuid,$2::uuid,$3,\'parquet_replay\')',identifier,LOCAL_TENANT_ID,instrument_id)
        await c.execute('insert into pa.provisioning(tenant_id,idempotency_key,request_hash,account_id) values($1::uuid,$2,$3,$4::uuid)',LOCAL_TENANT_ID,key,checksum,identifier)
        return identifier
