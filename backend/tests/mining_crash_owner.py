"""Test-only real worker owner which exits without any Python cleanup."""
import asyncio
import json
import os
from pathlib import Path
import sys

from apps.factor_mining_service.worker import preparation_environment
from apps.mvp_service.config import MvpResearchSettings
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
from platforms.factor_hub.adapters.mining_artifacts import MiningArtifacts
from platforms.factor_hub.adapters.postgres_mining_repository import PostgresMiningRepository
from platforms.factor_hub.application.mining_worker import MiningWorker
from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore


async def main():
    options=json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))
    root=Path(options['directory'])
    database_url=os.environ['XUNTRADE_CRASH_TEST_DATABASE_URL']
    settings=MvpResearchSettings(backend='postgres',database_url=database_url,artifact_local_dir=Path(options['objects']))
    store=FilesystemArtifactStore(settings.artifact_local_dir)
    repository=PostgresMiningRepository(database_url)
    original=repository.trial_progress
    async def progress(run_id,token,item):
        stop=(item['type']=='START' and options['mode'] in {'BEFORE_ADMISSION','AFTER_ADMISSION'}) or (
            item['type']=='DONE' and options['mode']=='AFTER_COMPUTE')
        if not stop or options['mode']!='BEFORE_ADMISSION' and item['type']=='START':
            await original(run_id,token,item)
        if stop:
            (root/'stopped').write_text('ready')
            while not (root/'exit-now').exists():
                await asyncio.sleep(.01)
            os._exit(91)
    repository.trial_progress=progress
    instance=MiningWorker(repository=repository,artifacts=MiningArtifacts(database_url,store),
        snapshots=DatasetSnapshotService(database_url=database_url,artifact_store=store,query_bars=None,history_reader=None),
        preparation_environment=preparation_environment(settings),directory=root/'processes',enabled=True)
    await instance.run_once()
    raise RuntimeError('test worker reached its terminal state before the injected crash')


if __name__=='__main__':
    asyncio.run(main())
