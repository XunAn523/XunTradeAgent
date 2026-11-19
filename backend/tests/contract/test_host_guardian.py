import hashlib
import json
from pathlib import Path
import os
import sys

import httpx
import psutil
import pytest

from scripts.worker_runtime import WorkerLauncher,WorkerRuntimeConflict
from scripts.host_guardian import Guardian,disk_budget,process_owned,write
from scripts.flink_checkpoint_guard import reconcile
from platforms.shared.adapters.object_store.publication_lock import publication_lock


def test_preboot_worker_pid_is_archived_without_touching_reused_process(tmp_path):
    backend=Path(__file__).resolve().parents[2]
    launcher=WorkerLauncher(backend,directory=tmp_path)
    record={'pid':os.getpid(),'created_at':psutil.boot_time()-10,'backend':str(backend),'module':'tests.worker_fixture'}
    write(launcher.record_path('test-fixture'),record)
    assert launcher.stop('test-fixture','tests.worker_fixture')['state']=='STOPPED'
    assert psutil.pid_exists(os.getpid())
    assert len(list((tmp_path/'previous-boots').glob('*.json')))==1
    current={**record,'created_at':psutil.Process().create_time()}
    write(launcher.record_path('test-fixture'),current)
    with pytest.raises(WorkerRuntimeConflict):launcher.stop('test-fixture','tests.worker_fixture')


def test_local_alerts_are_bounded_and_disk_reserve_prevents_recovery(tmp_path,monkeypatch):
    config=tmp_path/'config.json'
    write(config,{'control_root':str(tmp_path),'state_directory':str(tmp_path/'state')})
    guardian=Guardian(config)
    def no_space(*args):raise OSError('private-volume-secret')
    monkeypatch.setattr('scripts.host_guardian.disk_budget',no_space)
    assert guardian.tick()['reasons']==['DISK_RESERVE_LOW']
    guardian.tick()
    assert len((guardian.state/'events.jsonl').read_text().splitlines())==1
    assert 'private-volume-secret' not in (guardian.state/'status.json').read_text()
    with pytest.raises(OSError):disk_budget(tmp_path,10**30)


def test_guardian_singleton_excludes_duplicate_controller(tmp_path):
    config=tmp_path/'config.json'
    write(config,{'control_root':str(tmp_path),'state_directory':str(tmp_path/'state')})
    guardian=Guardian(config)
    with publication_lock(guardian.state/'guardian'):
        with pytest.raises(TimeoutError):guardian.run(once=True,backup=False)
    assert not (guardian.state/'process.json').exists()


def test_flink_requires_registered_checkpoint_and_passes_exact_restore_path(tmp_path):
    jar=tmp_path/'normalizer.jar';jar.write_bytes(b'reviewed-code')
    ident='1'*32;new='2'*32
    config={'jar':str(jar),'jar_sha256':hashlib.sha256(jar.read_bytes()).hexdigest(),
        'job_id':ident,'job_name':'normalizer','checkpoint_prefix':'file:/durable/checkpoints/',
        'program_args':['--bootstrap-servers','kafka:19092']}
    calls=[];running=True
    def handle(request):
        calls.append(request)
        if request.url.path=='/jobs/overview':return httpx.Response(200,json={'jobs':[{'jid':ident,'name':'normalizer','state':'RUNNING'}] if running else []})
        if request.url.path.endswith('/checkpoints'):return httpx.Response(200,json={'latest':{'completed':{'status':'COMPLETED','id':7,'external_path':'file:/durable/checkpoints/job/chk-7'}}})
        if request.url.path=='/jars/upload':return httpx.Response(200,json={'filename':'/tmp/registered.jar'})
        return httpx.Response(200,json={'jobid':json.loads(request.content)['jobId']})
    with httpx.Client(base_url='http://localhost',transport=httpx.MockTransport(handle)) as client:
        assert reconcile(config,{'CLICKHOUSE_PASSWORD':'private'},tmp_path,client=client)=='RUNNING'
        running=False
        assert reconcile(config,{'CLICKHOUSE_PASSWORD':'private'},tmp_path,client=client)=='RESTORED'
        body=json.loads(calls[-1].content)
        assert body['savepointPath']=='file:/durable/checkpoints/job/chk-7'
        assert body['allowNonRestoredState'] is False
        assert 'private' not in (tmp_path/'flink-checkpoint.json').read_text()
        (tmp_path/'flink-checkpoint.json').unlink()
        with pytest.raises(ValueError,match='No confirmed'):reconcile(config,{},tmp_path,client=client)
