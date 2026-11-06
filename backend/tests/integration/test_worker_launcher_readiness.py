"""The new launcher starts real independent idle research workers on a fresh PG."""
import asyncio
from pathlib import Path

import pytest

from apps.operations_service.bootstrap import RuntimeOperations
from scripts.worker_runtime import WorkerLauncher,runtime_plan,settings_hash,verify_dependencies


@pytest.mark.integration
async def test_launched_research_workers_reach_real_readiness_without_api_embedded_workers(fresh_database_url,tmp_path,monkeypatch):
    for key,value in {'DATABASE_URL':fresh_database_url,'MVP_RESEARCH_BACKEND':'postgres','FACTOR_MINING_ENABLED':'1',
            'ARTIFACT_LOCAL_DIR':str(tmp_path)}.items():monkeypatch.setenv(key,value)
    plan=runtime_plan();verify_dependencies(plan)
    assert [row['component'] for row in plan['workers']]==['versioned-backtest','factor-mining']
    launcher=WorkerLauncher(Path(__file__).resolve().parents[2],directory=tmp_path/'owned-workers')
    service=RuntimeOperations(cache_seconds=0);started=[]
    try:
        for row in plan['workers']:
            started.append(row)
            await asyncio.to_thread(launcher.start,row['component'],row['module'],settings_hash())
        async with asyncio.timeout(15):
            while True:
                status=await service.status()
                if status['status']=='ready':break
                await asyncio.sleep(.1)
        assert status['mode']=='RESEARCH'
        assert {row['component'] for row in status['workers'] if row['required']}=={'versioned-backtest','factor-mining'}
        assert all(row['state']=='READY' for row in status['workers'] if row['required'])
        assert status['queues']['strategies']['decisions_24h']==0
        for row in started:
            assert (await asyncio.to_thread(launcher.start,row['component'],row['module'],settings_hash()))['state']=='ALREADY_RUNNING'
    finally:
        for row in started:await asyncio.to_thread(launcher.stop,row['component'],row['module'])
        await service.close()
