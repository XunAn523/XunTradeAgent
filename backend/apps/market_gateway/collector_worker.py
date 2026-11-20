import asyncio
from apps.market_gateway.bootstrap import build_services
from apps.market_gateway.config import MarketGatewaySettings
from platforms.shared.runtime.stack import StackSettings
from platforms.shared.runtime.kafka_dispatch import KafkaDispatchWorker
from contextlib import AsyncExitStack
from apps.market_gateway.collection_handler import MarketCollectionHandler


async def main():
    settings=MarketGatewaySettings.from_environment()
    if not StackSettings.from_environment().unified:raise ValueError('Kafka collector requires unified mode')
    services=build_services(settings)
    services.query_bars._collection_owner=True
    async with AsyncExitStack() as resources:
        resources.push_async_callback(services.close)
        from apps.snapshot_service.bootstrap import build_snapshot_services
        from apps.workflow_service.bootstrap import enabled
        from platforms.data_hub.adapters.repositories.postgres.range_delivery_repository import RangeDeliveryRepository
        from platforms.data_hub.application.range_delivery import RangeDeliveryService
        snapshots=build_snapshot_services(services)
        resources.push_async_callback(snapshots.close)
        repository=RangeDeliveryRepository(settings.database_url)
        resources.push_async_callback(repository.close)
        ranges=RangeDeliveryService(repository,snapshots.snapshots,services.history_reader,services.query_bars)
        resources.push_async_callback(ranges.close)
        from apps.pa_service.bootstrap import enabled as pa_enabled
        active=enabled() or pa_enabled()
        handler=MarketCollectionHandler(services.collector,ranges,workflow_enabled=active)
        await KafkaDispatchWorker(settings.database_url,('market-interactive','market-detail','market-background'),handler.execute,
            capabilities={'data_range_delivery':active}).run()


if __name__=='__main__':asyncio.run(main())
