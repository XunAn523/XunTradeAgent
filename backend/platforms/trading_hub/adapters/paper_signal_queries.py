"""Tenant-scoped summaries and immutable details; no artifact or execution calls."""
import json
from uuid import UUID

from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.errors import DataHubError


class PaperSignalNotFound(DataHubError):
    code='PAPER_SIGNAL_NOT_FOUND'
    status_code=404


def decoded(value):return json.loads(value) if isinstance(value,str) else value


class PaperSignalQueries:
    def __init__(self,pool):self.pool=pool

    async def list(self,binding_id,*,offset=0,limit=20):
        binding_id=str(UUID(str(binding_id)))
        if type(offset) is not int or type(limit) is not int or not 0<=offset<=1000000 or not 1<=limit<=100:
            raise ValueError('Invalid signal pagination')
        pool=await self.pool()
        if not await pool.fetchval('select exists(select 1 from strategy.paper_execution_bindings where tenant_id=$1::uuid and binding_id=$2::uuid)',LOCAL_TENANT_ID,binding_id):
            raise PaperSignalNotFound('Paper binding was not found in this tenant')
        rows=await pool.fetch("""select signal_id,binding_id,strategy_id,strategy_revision,dataset_snapshot_id,open_time,bar_revision,state,
            order_id,input_hash,result_hash,processed_at,coalesce(result_json->>'reason',result_json#>>'{plan,reason}') as reason
            from strategy.paper_signal_runs where tenant_id=$1::uuid and binding_id=$2::uuid
            order by processed_at desc,signal_id desc limit $3 offset $4""",LOCAL_TENANT_ID,binding_id,limit,offset)
        total=await pool.fetchval('select count(*) from strategy.paper_signal_runs where tenant_id=$1::uuid and binding_id=$2::uuid',LOCAL_TENANT_ID,binding_id)
        return {'signals':[self.summary(row) for row in rows],'total':total,'offset':offset,'limit':limit}

    async def get(self,signal_id):
        row=await (await self.pool()).fetchrow("""select *,coalesce(result_json->>'reason',result_json#>>'{plan,reason}') as reason
            from strategy.paper_signal_runs where tenant_id=$1::uuid and signal_id=$2::uuid""",LOCAL_TENANT_ID,str(UUID(str(signal_id))))
        if not row:raise PaperSignalNotFound('Paper signal was not found in this tenant')
        return {**self.summary(row),'input':decoded(row['input_json']),'result':decoded(row['result_json'])}

    @staticmethod
    def summary(row):
        return {**{key:str(row[key]) for key in ('signal_id','binding_id','strategy_id','dataset_snapshot_id')},
            **{key:row[key] for key in ('strategy_revision','bar_revision','state','input_hash','result_hash','reason')},
            'order_id':str(row['order_id']) if row['order_id'] else None,'open_time':row['open_time'].isoformat(),'processed_at':row['processed_at'].isoformat()}
