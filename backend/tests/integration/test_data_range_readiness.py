"""An older healthy collector cannot accept a range-capable deployment."""
from contextlib import AsyncExitStack
import pytest

from apps.operations_service.bootstrap import RuntimeOperations
from platforms.shared.runtime.worker_heartbeat import WorkerHeartbeat
from tests.integration.test_kafka_dispatch import dispatch_environment


async def test_readiness_requires_every_range_collector_and_window_recovery(dispatch_environment,monkeypatch):
    monkeypatch.setenv('WORKFLOW_A_ENABLED','1')
    service=RuntimeOperations(cache_seconds=0)
    async def available():return None
    service.probes={name:available for name in service.probes}
    try:
        async with AsyncExitStack() as cleanup:
            collector=await cleanup.enter_async_context(WorkerHeartbeat(dispatch_environment,'market-collector'))
            recovery=await cleanup.enter_async_context(WorkerHeartbeat(dispatch_environment,'dispatch-recovery'))
            for worker in (collector,recovery):worker.mark('READY');await worker._touch()
            status=await service.status()
            selected=[row for row in status['workers'] if row['component'] in {'market-collector','dispatch-recovery'}]
            assert len(selected)==2 and all(row['state']=='CONFIGURATION_MISMATCH' for row in selected)
            assert all(row['error_class']=='DataRangeConfigurationMismatch' for row in selected)
            collector.capabilities={'data_range_delivery':True};recovery.capabilities={'data_range_windows':True}
            for worker in (collector,recovery):await worker._touch()
            status=await service.status()
            assert all(row['state']=='READY' for row in status['workers'] if row['component'] in {'market-collector','dispatch-recovery'})
            async with WorkerHeartbeat(dispatch_environment,'market-collector') as old:
                old.mark('READY');await old._touch()
                status=await service.status()
                assert next(row for row in status['workers'] if row['component']=='market-collector')['state']=='CONFIGURATION_MISMATCH'
    finally:await service.close()
