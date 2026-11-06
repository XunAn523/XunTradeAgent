import asyncio
import hashlib
from uuid import uuid4

import pytest

from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
from platforms.shared.kernel.errors import AgentSnapshotHashMismatchError
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID


def process_publish(root,barrier,results):
    from pathlib import Path
    content=b'controlled cross-process publication\0'*4096
    async def run():
        store=FilesystemArtifactStore(Path(root))
        barrier.wait(timeout=10)
        output=[]
        for _ in range(3):
            artifact=await store.put_immutable(content,tenant_id=LOCAL_TENANT_ID,artifact_id=str(uuid4()),kind='process-fixture',
                content_type='application/octet-stream',retention_class='test')
            assert await store.open_verified(artifact)==content
            output.append(artifact.uri)
        results.put(output)
    asyncio.run(run())


def crash_with_publication_lock(target):
    import os
    from pathlib import Path
    from platforms.shared.adapters.object_store.publication_lock import publication_lock
    target=Path(target);target.parent.mkdir(parents=True,exist_ok=True)
    with publication_lock(target):os._exit(23)


def hold_empty_lock_file(target,ready,release):
    import os
    from pathlib import Path
    with Path(target).with_name(Path(target).name+'.lock').open('a+b') as stream:
        if os.name=='nt':
            import msvcrt
            msvcrt.locking(stream.fileno(),msvcrt.LK_NBLCK,1)
        else:
            import fcntl
            fcntl.flock(stream.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        ready.set()
        assert release.wait(10)


async def test_empty_sidecar_owned_by_another_process_waits_without_writing(tmp_path):
    import multiprocessing
    from platforms.shared.adapters.object_store.publication_lock import publication_lock
    target=tmp_path/'empty-fixture'
    context=multiprocessing.get_context('spawn')
    ready,release=context.Event(),context.Event()
    process=context.Process(target=hold_empty_lock_file,args=(str(target),ready,release))
    process.start()
    try:
        assert await asyncio.to_thread(ready.wait,5)
        assert target.with_name(target.name+'.lock').stat().st_size==0
        with pytest.raises(TimeoutError):
            with publication_lock(target,timeout=.05):
                pytest.fail('A second process entered the owned range')
        release.set()
        await asyncio.to_thread(process.join,5)
        assert process.exitcode==0
        with publication_lock(target,timeout=.2):
            assert target.with_name(target.name+'.lock').stat().st_size==0
    finally:
        release.set()
        if process.is_alive():process.terminate();process.join(5)


async def test_concurrent_same_content_writers_and_readers_see_one_complete_artifact(tmp_path):
    store=FilesystemArtifactStore(tmp_path)
    content=b'controlled concurrent immutable content\0'*8192
    async def write_read():
        result=await store.put_immutable(content,tenant_id=LOCAL_TENANT_ID,artifact_id=str(uuid4()),kind='concurrency-fixture',
            content_type='application/octet-stream',retention_class='test')
        # Readers race with every other publisher; no partial bytes or shared temp.
        from urllib.parse import urlparse
        from urllib.request import url2pathname
        from pathlib import Path
        path=Path(url2pathname(urlparse(result.uri).path))
        assert await asyncio.to_thread(path.read_bytes)==content
        return result
    results=await asyncio.gather(*(write_read() for _ in range(48)))
    assert len({row.uri for row in results})==1
    assert all(row.sha256==hashlib.sha256(content).hexdigest() for row in results)
    assert not list(tmp_path.rglob('*.tmp'))


async def test_existing_corrupt_content_is_not_silently_replaced(tmp_path):
    store=FilesystemArtifactStore(tmp_path)
    content=b'controlled immutable fixture'
    payload=dict(tenant_id=LOCAL_TENANT_ID,artifact_id=str(uuid4()),kind='fixture',content_type='application/octet-stream',retention_class='test')
    await store.put_immutable(content,**payload)
    target=next(path for path in tmp_path.rglob('*') if path.is_file() and len(path.name)==64)
    target.write_bytes(b'corrupted evidence retained')
    with pytest.raises(AgentSnapshotHashMismatchError):await store.put_immutable(content,**payload)
    assert target.read_bytes()==b'corrupted evidence retained'


async def test_independent_processes_share_publication_ownership(tmp_path):
    import multiprocessing
    context=multiprocessing.get_context('spawn')
    barrier=context.Barrier(4);results=context.Queue()
    processes=[context.Process(target=process_publish,args=(str(tmp_path),barrier,results)) for _ in range(4)]
    try:
        for process in processes:process.start()
        await asyncio.gather(*(asyncio.to_thread(process.join,15) for process in processes))
        assert all(process.exitcode==0 for process in processes)
        outputs=[results.get(timeout=2) for _ in processes]
        assert len({uri for output in outputs for uri in output})==1
        assert not list(tmp_path.rglob('*.tmp'))
    finally:
        for process in processes:
            if process.is_alive():process.terminate();process.join(5)
        results.close();results.join_thread()


async def test_process_crash_releases_publication_lock_without_manual_cleanup(tmp_path):
    import multiprocessing
    content=b'controlled lock-owner crash'
    digest=hashlib.sha256(content).hexdigest()
    target=tmp_path/LOCAL_TENANT_ID/'sha256'/digest[:2]/digest
    process=multiprocessing.get_context('spawn').Process(target=crash_with_publication_lock,args=(str(target),))
    process.start()
    try:
        await asyncio.to_thread(process.join,10)
        assert process.exitcode==23
        store=FilesystemArtifactStore(tmp_path)
        async with asyncio.timeout(3):
            artifact=await store.put_immutable(content,tenant_id=LOCAL_TENANT_ID,artifact_id=str(uuid4()),kind='crash-fixture',
                content_type='application/octet-stream',retention_class='test')
        assert await store.open_verified(artifact)==content
    finally:
        if process.is_alive():process.terminate();process.join(5)
