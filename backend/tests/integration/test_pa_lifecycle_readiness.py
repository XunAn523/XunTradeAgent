from contextlib import AsyncExitStack
from apps.operations_service.bootstrap import RuntimeOperations
from platforms.shared.runtime.worker_heartbeat import WorkerHeartbeat
from tests.integration.test_kafka_dispatch import dispatch_environment

async def test_pa_readiness_requires_lifecycle_capability_in_worker_and_recovery(dispatch_environment,monkeypatch):
    monkeypatch.setenv('WORKFLOW_B_ENABLED','1');monkeypatch.setenv('EXECUTION_MODE','paper')
    service=RuntimeOperations(cache_seconds=0)
    async def available():return None
    service.probes={name:available for name in service.probes}
    try:
        async with AsyncExitStack() as resources:
            workers=[await resources.enter_async_context(WorkerHeartbeat(dispatch_environment,name)) for name in ('pa-workflow','dispatch-recovery')]
            for w in workers:w.mark('READY');await w._touch()
            selected=lambda s:[r for r in s['workers'] if r['component'] in {'pa-workflow','dispatch-recovery'}]
            assert all(r['error_class']=='PALifecycleConfigurationMismatch' for r in selected(await service.status()))
            for w in workers:w.capabilities={'pa_order_lifecycle':True};await w._touch()
            assert all(r['error_class']=='PAManagementConfigurationMismatch' for r in selected(await service.status()))
            for w in workers:w.capabilities={'pa_order_lifecycle':True,'pa_management':True};await w._touch()
            assert all(r['state']=='READY' for r in selected(await service.status()))
            async with WorkerHeartbeat(dispatch_environment,'pa-workflow') as old:
                old.mark('READY');await old._touch()
                assert next(r for r in selected(await service.status()) if r['component']=='pa-workflow')['state']=='CONFIGURATION_MISMATCH'
    finally:await service.close()
