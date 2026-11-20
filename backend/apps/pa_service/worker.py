import asyncio,re
from apps.market_gateway.bootstrap import build_services
from apps.market_gateway.config import MarketGatewaySettings
from apps.snapshot_service.bootstrap import build_snapshot_services
from apps.pa_service.bootstrap import enabled
from platforms.workflow_hub.application.pa_inputs import PAInputs
from platforms.workflow_hub.application.pa_analysis import PAAnalysis
from platforms.workflow_hub.application.pa_execution import PAExecution
from platforms.workflow_hub.application.pa_feedback import PAFeedback
from platforms.workflow_hub.application.pa_orders import PAOrders
from platforms.workflow_hub.application.pa_management import PAManagement
from platforms.workflow_hub.adapters.pa_engine import PAEngineProvider
from platforms.shared.runtime.kafka_dispatch import KafkaDispatchWorker

async def main():
    if not enabled():raise ValueError('WORKFLOW_B_ENABLED must be enabled')
    settings=MarketGatewaySettings.from_environment();market=build_services(settings);snapshots=build_snapshot_services(market)
    inputs=PAInputs(settings.database_url,snapshots.snapshots);analysis=PAAnalysis(inputs,PAEngineProvider())
    execution=PAExecution(inputs,analysis.analytics.facts)
    feedback=PAFeedback(inputs,analysis.analytics,execution.writer.ledger)
    orders=PAOrders(inputs,execution.writer.ledger)
    management=PAManagement(inputs)
    async def execute(grant):
        if grant['payload']['phase']=='POLICY_EXPIRY':
            identifier=grant['payload']['policy_id']
            return bool(await management.revoke(identifier,'policy-expiry:'+identifier,'PA_POLICY_EXPIRED',lease=grant))
        try:
            if grant['payload']['phase']=='DATA':return await inputs.data(grant)
            if grant['payload']['phase']=='EXECUTION':return await execution.execute(grant)
            if grant['payload']['phase']=='RECONCILIATION':return await feedback.execute(grant)
            if grant['payload']['phase']=='ORDER_CONTROL':return await orders.execute_cancel(grant)
            if grant['payload']['phase']=='PLAN_EXPIRY':return await orders.execute_expiry(grant)
            return await analysis.execute(grant)
        except Exception as error:
            from platforms.shared.kernel.errors import AgentModelUnavailableError,AgentTradeSignalInvalidError
            from platforms.data_hub.domain.data_use import DataUseDeniedError
            # Infrastructure failures retain the dispatch retry/backoff; they do
            # not convert a valid plan into a permanently failed business run.
            if not isinstance(error,(ValueError,AgentModelUnavailableError,AgentTradeSignalInvalidError,DataUseDeniedError)):raise
            code=str(error) if isinstance(error,ValueError) and re.fullmatch('PA_[A-Z0-9_]+',str(error)) else 'PA_'+type(error).__name__.upper()[:80]
            identifier=grant['payload']['request_id']
            async with (await inputs.pool()).acquire() as c,c.transaction():
                await inputs.fence(c,str(grant['dispatch_id']),str(grant['lease_token']))
                if code=='PA_MODEL_BUDGET_REQUIRED':
                    await c.execute("update pa.runs set reason=$2 where run_id=$1::uuid and state='ANALYZING'",identifier,code)
                else:
                    await c.execute("update pa.runs set state='FAILED',reason=$2 where run_id=$1::uuid and state in ('ANALYZING','APPROVED','EXECUTING','OBSERVING')",identifier,code)
                    await c.execute("update pa.data_requests set state='FAILED',reason=$2 where request_id=$1::uuid and state not in ('PAUSED','CANCELLED')",identifier,code)
            return True
    try:await KafkaDispatchWorker(settings.database_url,('pa-workflow',),execute,capabilities={'pa_order_lifecycle':True,'pa_management':True}).run()
    finally:await execution.close();await analysis.close();await inputs.close();await snapshots.close();await market.close()

if __name__=='__main__':asyncio.run(main())
