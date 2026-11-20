"""One approved plan, one Kafka command, one existing Paper order writer."""
import json
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.application.pa_inputs import account_context
from platforms.workflow_hub.application.pa_order_context import authority
from platforms.workflow_hub.domain.pa_plans import check_plan
from platforms.trading_hub.application.paper_order_writer import PaperOrderWriter
from platforms.trading_hub.domain.models import OrderIntent,OrderSide,OrderType,QuoteSnapshot,TimeInForce
from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.application.data_policy import resolve_profile
from platforms.data_hub.domain.data_use import DataUse,require_data_use

class PAExecution:
    def __init__(self,inputs,facts):self.inputs,self.facts=inputs,facts;self.writer=PaperOrderWriter(inputs.database_url)
    async def close(self):await self.writer.close()
    async def execute(self,grant):
        identifier=grant['payload']['request_id'];plan_id=grant['payload']['plan_id'];repo=self.inputs
        if str(grant['aggregate_id'])!=identifier:raise ValueError('PA_EXECUTION_DISPATCH_SCOPE')
        previous=await (await repo.pool()).fetchrow('select * from pa.executions where plan_id=$1::uuid',plan_id)
        if previous:return True
        run,snapshot=await repo.analysis_snapshot(identifier)
        bars=await self.facts.latest_closed_bars(provider_id='parquet_replay',instrument_id=snapshot.instrument_id,timeframe='1d',limit=1)
        if len(bars)!=1 or bars[0]!=snapshot.closed_bars[-1]:raise ValueError('PA_CURRENT_QUOTE_DIFFERS_REANALYZE')
        bar=bars[0]
        quote=QuoteSnapshot('parquet_replay',bar.instrument_id,bar.timeframe,bar.close,bar.close_time,canonical_hash(bar.to_dict()))
        async with (await repo.pool()).acquire() as c,c.transaction():
            profile=await resolve_profile(c,'parquet_replay','EQUITY')
            for use in (DataUse.PAPER,DataUse.ORDER_INTENT):require_data_use('parquet_replay',use,profile=profile)
            row,plan=await authority(c,plan_id)
            await repo.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
            current_run=await repo._run(c,identifier)
            if str(row['run_id'])!=identifier or current_run['state']!='APPROVED':raise ValueError('PA_APPROVED_EXECUTION_REQUIRED')
            current=await account_context(c,str(plan.account_id),plan.instrument_id)
            check_plan(plan,current,await c.fetchval('select clock_timestamp()'))
            if plan.action=='CANCEL_ORDER':
                order=await self.writer.ledger.order(c,str(plan.cancel_order_id),lock=True)
                if str(order['account_id'])!=str(plan.account_id) or order['source_type']=='PROTECTION':raise ValueError('PA_CANCEL_PROTECTED_OR_FOREIGN_ORDER')
                if order['status'] not in {'ACCEPTED','PARTIALLY_FILLED'}:raise ValueError('PA_CANCEL_ORDER_ALREADY_TERMINAL')
                await self.writer.ledger._change(c,str(plan.cancel_order_id),'CANCELLED','order.cancelled',{'reason':'PA_APPROVED_CANCEL','plan_id':plan_id},await c.fetchval('select clock_timestamp()'))
                receipt={'action':'CANCEL_ORDER','order_id':str(plan.cancel_order_id),'status':'CANCELLED'}
            else:
                intent=OrderIntent(plan.instrument_id,AssetClass.EQUITY,OrderSide.BUY if plan.action=='ENTER_LONG' else OrderSide.SELL,
                    OrderType(plan.order_type),plan.quantity,plan.limit_price,plan.stop_loss_price,plan.take_profit_price,TimeInForce.GTC,quote,'pa-plan:'+plan_id)
                accepted=await self.writer.accept(c,intent,account_id=str(plan.account_id),source_type='AGENT',source_id=plan_id,frozen={'pa_order_request':{'plan_id':plan_id}})
                receipt=accepted.to_dict()
            receipt|={'plan_id':plan_id,'plan_hash':plan.identity(),'approval_id':str(row['approval_id']),'approval_mode':row['mode'],'data_label':'模拟数据 · 自有合成行情','live_qualified':False}
            await c.execute('insert into pa.executions(plan_id,approval_id,order_id,receipt,receipt_hash) values($1::uuid,$2,$3::uuid,$4::jsonb,$5)',plan_id,row['approval_id'],receipt['order_id'],json.dumps(receipt),canonical_hash(receipt))
            await c.execute("update pa.runs set state='EXECUTING',reason='PA_ORDER_ACCEPTED',updated_at=clock_timestamp() where run_id=$1::uuid",identifier)
            if plan.action=='CANCEL_ORDER':
                await repo.enqueue_in(c,'pa-workflow',identifier,'pa-reconcile-cancel:'+plan_id,{'request_id':identifier,'phase':'RECONCILIATION','cause_key':'cancel:'+plan_id})
        return True
