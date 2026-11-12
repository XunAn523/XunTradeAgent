import asyncio
from apps.market_gateway.bootstrap import build_services
from apps.market_gateway.config import MarketGatewaySettings
from apps.agent_service.bootstrap import build_agent_services
from platforms.shared.runtime.stack import StackSettings
from platforms.shared.runtime.kafka_dispatch import KafkaDispatchWorker


async def main():
    settings=MarketGatewaySettings.from_environment()
    if not StackSettings.from_environment().unified:raise ValueError('Kafka Agent requires unified mode')
    market=build_services(settings)
    agent=build_agent_services(market)
    try:await KafkaDispatchWorker(settings.database_url,('agent',),agent.runs.execute_queued).run()
    finally:await agent.close();await market.close()


if __name__=='__main__':asyncio.run(main())
