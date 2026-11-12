"""Only publish due recovery commands; execution always returns through Kafka."""
import asyncio
from apps.market_gateway.config import MarketGatewaySettings
from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository
from platforms.shared.runtime.worker_heartbeat import WorkerHeartbeat


async def main():
    settings=MarketGatewaySettings.from_environment()
    repository=DispatchRepository(settings.database_url)
    try:
        async with WorkerHeartbeat(settings.database_url,'dispatch-recovery') as health:
            health.mark('READY')
            while True:
                await repository.recover_due()
                await asyncio.sleep(1)
    finally:await repository.close()


if __name__=='__main__':asyncio.run(main())
