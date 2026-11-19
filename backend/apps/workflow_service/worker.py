import asyncio
from contextlib import AsyncExitStack

from apps.workflow_service.bootstrap import build_workflow_repository,model_enabled
from platforms.shared.runtime.kafka_dispatch import KafkaDispatchWorker
from platforms.workflow_hub.application.worker import WorkflowWorker
from platforms.workflow_hub.application.attribution import BacktestAttributionService
from platforms.workflow_hub.application.data_delivery import DataDeliveryService
from platforms.workflow_hub.application.study import StudyDesignService
from platforms.workflow_hub.domain.contracts import Stage


async def main():
    repository = build_workflow_repository()
    if repository is None:
        raise ValueError('WORKFLOW_A_ENABLED must be explicitly enabled')
    async with AsyncExitStack() as resources:
        resources.push_async_callback(repository.close)
        attribution=BacktestAttributionService(repository)
        resources.push_async_callback(attribution.close)
        from apps.market_gateway.bootstrap import build_services
        from apps.snapshot_service.bootstrap import build_snapshot_services
        market=build_services()
        resources.push_async_callback(market.close)
        snapshots=build_snapshot_services(market)
        resources.push_async_callback(snapshots.close)
        from platforms.data_hub.adapters.repositories.postgres.range_delivery_repository import RangeDeliveryRepository
        ranges=RangeDeliveryRepository(repository.database_url)
        resources.push_async_callback(ranges.close)
        delivery=DataDeliveryService(repository,snapshots.snapshots,market.collector,ranges=ranges)
        study=StudyDesignService(repository,snapshots.snapshots)
        handlers={Stage.DATA_CHECK:delivery.execute,Stage.RESEARCH_DESIGN:study.execute}
        from platforms.workflow_hub.application.combinations import CombinationService
        combinations=CombinationService(repository,snapshots.snapshots)
        resources.push_async_callback(combinations.close)
        handlers[Stage.COMBINATION]=combinations.execute
        from platforms.workflow_hub.application.bundle_research import BundleResearchService
        bundles=BundleResearchService(repository,snapshots.snapshots)
        resources.push_async_callback(bundles.close)
        handlers[Stage.ASSEMBLY_BACKTEST]=bundles.execute
        from platforms.workflow_hub.application.research_feedback import ResearchFeedbackService
        feedback=ResearchFeedbackService(repository,snapshots.snapshots)
        resources.push_async_callback(feedback.close)
        handlers[Stage.ATTRIBUTION]=feedback.execute
        from platforms.workflow_hub.application.independent_validation import IndependentValidationService
        independent=IndependentValidationService(repository,snapshots.snapshots)
        resources.push_async_callback(independent.close)
        handlers[Stage.INDEPENDENT_VALIDATION]=independent.execute
        from platforms.workflow_hub.application.paper_admission import BundlePaperAdmission
        admission=BundlePaperAdmission(repository,snapshots.snapshots)
        resources.push_async_callback(admission.close)
        handlers[Stage.PAPER_ADMISSION]=admission.execute
        from platforms.workflow_hub.application.paper_runtime import BundlePaperRuntime
        paper_runtime=BundlePaperRuntime(repository,snapshots.snapshots,market.history_reader)
        resources.push_async_callback(paper_runtime.close)
        handlers[Stage.PAPER_RUNNING]=paper_runtime.execute
        from platforms.workflow_hub.application.runtime_feedback import RuntimeFeedbackService
        runtime_feedback=RuntimeFeedbackService(repository,snapshots.snapshots,market.history_reader)
        resources.push_async_callback(runtime_feedback.close)
        handlers[Stage.RECONCILIATION]=runtime_feedback.execute
        if model_enabled():
            from platforms.workflow_hub.adapters.model_provider import ProposalProvider
            from platforms.workflow_hub.application.model_proposals import ProposalService
            handlers[Stage.FACTOR_SEARCH]=ProposalService(repository,snapshots.snapshots,ProposalProvider(credentials=False)).stage
        handler = WorkflowWorker(repository, handlers)
        from platforms.workflow_hub.application.dependencies import DependencyNotifications
        dependencies=DependencyNotifications(repository)
        async def execute(grant):
            if grant['kind']=='workflow-wake':return await dependencies.execute(grant)
            return await (attribution.execute(grant) if grant['kind']=='attribution' else handler.execute(grant))
        await KafkaDispatchWorker(repository.database_url,('workflow','attribution','workflow-wake'),execute).run()


if __name__=='__main__':
    asyncio.run(main())
