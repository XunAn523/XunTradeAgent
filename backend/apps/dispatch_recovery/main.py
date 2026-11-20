"""Only publish due recovery commands; execution always returns through Kafka."""
import asyncio
from apps.market_gateway.config import MarketGatewaySettings
from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository
from platforms.shared.runtime.worker_heartbeat import WorkerHeartbeat


async def main():
    settings=MarketGatewaySettings.from_environment()
    repository=DispatchRepository(settings.database_url)
    from apps.workflow_service.bootstrap import enabled
    from platforms.data_hub.adapters.repositories.postgres.range_delivery_repository import RangeDeliveryRepository
    active=enabled()
    ranges=RangeDeliveryRepository(settings.database_url) if active else None
    from platforms.workflow_hub.adapters.repository import WorkflowRepository
    from platforms.workflow_hub.application.future_holdout import release_reviewed_future_designs
    workflows=WorkflowRepository(settings.database_url) if active else None
    from apps.pa_service.bootstrap import enabled as pa_enabled
    from platforms.workflow_hub.application.pa_orders import register_existing_expiries
    from platforms.workflow_hub.application.pa_management import PAManagement
    pa_active=pa_enabled()
    try:
        async with WorkerHeartbeat(settings.database_url,'dispatch-recovery',capabilities={'data_range_windows':active,'pa_order_lifecycle':pa_active,'pa_management':pa_active}) as health:
            health.mark('READY')
            while True:
                await repository.recover_due()
                if ranges is not None:await ranges.release_windows()
                if workflows is not None:await release_reviewed_future_designs(workflows)
                if pa_active:await register_existing_expiries(repository)
                if pa_active:await PAManagement(repository).register_policy_expiries()
                await asyncio.sleep(1)
    finally:
        if ranges is not None:await ranges.close()
        if workflows is not None:await workflows.close()
        await repository.close()


if __name__=='__main__':asyncio.run(main())
