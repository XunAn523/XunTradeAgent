import asyncio
from apps.market_gateway.bootstrap import build_services
from apps.market_gateway.config import MarketGatewaySettings
from platforms.shared.runtime.stack import StackSettings
from platforms.shared.runtime.kafka_dispatch import KafkaDispatchWorker


async def main():
    settings=MarketGatewaySettings.from_environment()
    if not StackSettings.from_environment().unified:raise ValueError('Kafka collector requires unified mode')
    services=build_services(settings)
    services.query_bars._collection_owner=True
    async def handle(grant):
        await services.collector.perform_payload(grant['payload'])
        return True
    try:await KafkaDispatchWorker(settings.database_url,('market-interactive','market-detail','market-background'),handle).run()
    finally:await services.close()


if __name__=='__main__':asyncio.run(main())
