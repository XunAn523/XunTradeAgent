import asyncio

from apps.workflow_service.bootstrap import build_workflow_repository,model_enabled
from platforms.shared.runtime.kafka_dispatch import KafkaDispatchWorker
from platforms.workflow_hub.adapters.model_provider import ProposalProvider
from platforms.workflow_hub.application.model_proposals import ProposalService


async def main():
    if not model_enabled():raise ValueError('WORKFLOW_LLM_ENABLED must be explicitly enabled')
    repository=build_workflow_repository()
    try:
        service=ProposalService(repository,None,ProposalProvider())
        await KafkaDispatchWorker(repository.database_url,('model-proposal',),service.execute).run()
    finally:await repository.close()


if __name__=='__main__':asyncio.run(main())
