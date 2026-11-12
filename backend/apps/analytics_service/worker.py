import asyncio
from apps.market_gateway.config import MarketGatewaySettings
from platforms.shared.adapters.analytics import AnalyticsStore
from platforms.shared.runtime.kafka_dispatch import KafkaDispatchWorker


async def main():
    settings=MarketGatewaySettings.from_environment()
    store=AnalyticsStore(settings.database_url)
    try:await KafkaDispatchWorker(settings.database_url,('projection',),store.project).run()
    finally:await store.close()


if __name__=='__main__':asyncio.run(main())
