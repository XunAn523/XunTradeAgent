import json

import httpx
import pytest

from tests.flink_pipeline_support import FlinkCluster


def test_cluster_refuses_non_ci_or_non_dedicated_environment(tmp_path,monkeypatch):
    monkeypatch.delenv('GITHUB_ACTIONS',raising=False)
    monkeypatch.setenv('XUNTRADE_TEST_PIPELINE_REQUIRED','1')
    with pytest.raises(RuntimeError,match='dedicated isolated CI'):FlinkCluster(tmp_path)
    monkeypatch.setenv('GITHUB_ACTIONS','true')
    monkeypatch.setenv('XUNTRADE_TEST_PIPELINE_REQUIRED','0')
    with pytest.raises(RuntimeError,match='dedicated isolated CI'):FlinkCluster(tmp_path)


def cluster(tmp_path,monkeypatch):
    monkeypatch.setenv('GITHUB_ACTIONS','true')
    monkeypatch.setenv('XUNTRADE_TEST_PIPELINE_REQUIRED','1')
    return FlinkCluster(tmp_path)


def test_cleanup_refuses_container_with_changed_ownership(tmp_path,monkeypatch):
    from tests import flink_pipeline_support as support
    instance=cluster(tmp_path,monkeypatch);instance.containers=['owned-at-creation']
    calls=[]
    def inspect(*args,**kwargs):
        calls.append(args)
        assert args==('docker','inspect','owned-at-creation')
        return json.dumps([{'Config':{'Labels':{'xuntrade.validation-token':'different'}}}])
    monkeypatch.setattr(support,'command',inspect)
    with pytest.raises(RuntimeError,match='cleanup failed'):instance.close()
    assert len(calls)==1


def test_restore_request_never_discards_unmapped_state(tmp_path,monkeypatch):
    instance=cluster(tmp_path,monkeypatch)
    instance.http.close()
    requests=[]
    def response(request):
        requests.append(request)
        if request.url.path=='/jars/upload':return httpx.Response(200,json={'filename':'/tmp/upload/accepted.jar'})
        if request.url.path=='/jars/accepted.jar/run':
            body=json.loads(request.content)
            assert body['allowNonRestoredState'] is False
            assert body['savepointPath']=='file:///validation-checkpoints/accepted-savepoint'
            assert body['parallelism']==1
            assert body['programArgsList'][-4:]==['--checkpoint-interval-ms','1000','--retain-checkpoints','true']
            return httpx.Response(200,json={'jobid':'owned-job'})
        assert request.url.path=='/jobs/owned-job'
        return httpx.Response(200,json={'state':'RUNNING'})
    instance.http=httpx.Client(base_url='http://localhost:8081',transport=httpx.MockTransport(response))
    jar=tmp_path/'fixture.jar';jar.write_bytes(b'controlled jar upload')
    try:
        assert instance.run(jar,group='owned-group',savepoint='file:///validation-checkpoints/accepted-savepoint')=='owned-job'
        assert len(requests)==3
    finally:
        instance.jobs=[];instance.close()
