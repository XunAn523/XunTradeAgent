import asyncio

from apps.workflow_service.bootstrap import build_workflow_repository
from platforms.shared.runtime.kafka_dispatch import KafkaDispatchWorker
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.application.attribution import BacktestAttributionService


async def main():
    repository = build_workflow_repository()
    if repository is None:
        raise ValueError('WORKFLOW_A_ENABLED must be explicitly enabled')
    attribution=BacktestAttributionService(repository)
    try:
        handler = WorkflowWorker(repository, {})
        async def execute(grant):
            return await (attribution.execute(grant) if grant['kind']=='attribution' else handler.execute(grant))
        await KafkaDispatchWorker(repository.database_url,('workflow','attribution'),execute).run()
    finally:
        await attribution.close()
        await repository.close()


if __name__=='__main__':
    asyncio.run(main())
