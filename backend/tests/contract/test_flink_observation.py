from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import json
from threading import Thread
import time
from types import SimpleNamespace

import pytest

from apps.operations_service.flink_observation import (
    JOB_NAME,MAX_RESPONSE_BYTES,FlinkJobUnavailable,FlinkCheckpointUnavailable,
    FlinkCheckpointStale,FlinkResponseInvalid,observe_flink,
)


@pytest.fixture
def flink_rest():
    state=SimpleNamespace(jobs=[{'jid':'a'*32,'name':JOB_NAME,'state':'RUNNING'}],
        checkpoints={'counts':{'completed':2},'latest':{'completed':{
            'status':'COMPLETED','latest_ack_timestamp':int(time.time()*1000),'external_path':'PRIVATE_CHECKPOINT_PATH'}}},
        mode='normal',requests=[])
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_GET(self):
            state.requests.append(self.path)
            document={'jobs':state.jobs} if self.path=='/jobs/overview' else state.checkpoints
            payload=json.dumps(document).encode()
            self.send_response(200)
            self.send_header('Content-Type','application/json')
            self.send_header('Content-Length',str(MAX_RESPONSE_BYTES+1 if state.mode=='oversized' else len(payload)))
            self.end_headers()
            try:
                if state.mode=='oversized':return
                if state.mode=='drip':
                    for value in payload:
                        self.wfile.write(bytes([value]));self.wfile.flush();time.sleep(.15)
                else:self.wfile.write(payload)
            except (BrokenPipeError,ConnectionResetError):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    server.daemon_threads=True
    thread=Thread(target=lambda:server.serve_forever(poll_interval=.01),daemon=True)
    thread.start();state.url='http://127.0.0.1:'+str(server.server_port)
    try:yield state
    finally:server.shutdown();server.server_close();thread.join(2)


async def test_running_job_requires_a_recent_completed_checkpoint_and_redacts_path(flink_rest):
    value=await observe_flink(flink_rest.url)
    assert value['state']=='RUNNING' and value['checkpoints_completed']==2 and value['checkpoint_age_seconds']<5
    assert 'PRIVATE_CHECKPOINT_PATH' not in json.dumps(value)
    assert flink_rest.requests==['/jobs/overview','/jobs/'+'a'*32+'/checkpoints']


@pytest.mark.parametrize('state',['MISSING','RESTARTING','FAILED','DUPLICATE'])
async def test_missing_failed_restarting_or_duplicate_normalizers_are_not_available(flink_rest,state):
    if state=='MISSING':flink_rest.jobs=[]
    elif state=='DUPLICATE':flink_rest.jobs*=2
    else:flink_rest.jobs[0]['state']=state
    with pytest.raises(FlinkJobUnavailable):await observe_flink(flink_rest.url)
    assert flink_rest.requests==['/jobs/overview']


@pytest.mark.parametrize('state',['MISSING','IN_PROGRESS','STALE','FUTURE','BAD_TIMESTAMP','BOOLEAN_COUNT'])
async def test_incomplete_or_invalid_checkpoints_never_report_ready(flink_rest,state):
    expected=FlinkCheckpointUnavailable
    completed=flink_rest.checkpoints['latest']['completed']
    if state=='MISSING':flink_rest.checkpoints['latest']['completed']=None
    elif state=='IN_PROGRESS':completed['status']='IN_PROGRESS'
    elif state in {'STALE','FUTURE'}:
        completed['latest_ack_timestamp']=int((time.time()+(-121 if state=='STALE' else 6))*1000)
        expected=FlinkCheckpointStale
    elif state=='BAD_TIMESTAMP':completed['latest_ack_timestamp']='private-incorrect-clock';expected=FlinkResponseInvalid
    else:flink_rest.checkpoints['counts']['completed']=True
    with pytest.raises(expected):await observe_flink(flink_rest.url)


async def test_response_size_and_absolute_deadline_are_bounded(flink_rest):
    import asyncio
    flink_rest.mode='oversized'
    with pytest.raises(FlinkResponseInvalid):await observe_flink(flink_rest.url)
    flink_rest.mode='drip'
    async with asyncio.timeout(2.5):
        with pytest.raises(TimeoutError):await observe_flink(flink_rest.url)


async def test_completed_http10_response_may_release_its_socket_immediately(flink_rest,monkeypatch):
    from apps.operations_service import flink_observation as observation
    original=observation.http.client.HTTPConnection
    class Transport:
        def __init__(self,socket):self.socket=socket;self.finished=False
        def __getattr__(self,name):return getattr(self.socket,name)
        def settimeout(self,value):
            if self.finished:raise OSError(9,'Bad file descriptor')
            self.socket.settimeout(value)
    class ImmediateClose(original):
        def connect(self):
            super().connect();self.sock=Transport(self.sock)
        def getresponse(self):
            transport=self.sock
            response=super().getresponse()
            read=response.read1
            def finish(*args,**kwargs):
                result=read(*args,**kwargs)
                if response.length==0 or response.isclosed():
                    response.close();transport.finished=True
                return result
            response.read1=finish
            return response
    monkeypatch.setattr(observation.http.client,'HTTPConnection',ImmediateClose)
    assert (await observe_flink(flink_rest.url))['state']=='RUNNING'


async def test_runtime_exposes_only_job_summary_and_safe_error_class(flink_rest,tmp_path):
    from apps.operations_service.bootstrap import RuntimeOperations
    from apps.market_gateway.config import MarketGatewaySettings
    from apps.mvp_service.config import MvpResearchSettings
    service=RuntimeOperations(MarketGatewaySettings(market_ingestion_backend='postgres',flink_rest_url=flink_rest.url),
        MvpResearchSettings(artifact_local_dir=tmp_path))
    try:
        running=await service._probe('flink')
        assert running['state']=='UP' and running['job']['checkpoints_completed']==2
        flink_rest.jobs=[]
        stopped=await service._probe('flink')
        assert stopped['state']=='UNAVAILABLE' and stopped['error_class']=='FlinkJobUnavailable' and stopped['job'] is None
        from dataclasses import replace
        service.market=replace(service.market,flink_rest_url='http://PRIVATE_USER:PRIVATE_PASSWORD@127.0.0.1:1')
        invalid=await service._probe('flink')
        assert invalid['error_class']=='ValueError' and 'PRIVATE_' not in json.dumps(invalid)
    finally:await service.close()


async def test_captured_flink_120_checkpoint_response_uses_native_ack_timestamp(flink_rest):
    from pathlib import Path
    captured=json.loads((Path(__file__).resolve().parents[1]/'fixtures/flink-1.20-completed-checkpoint.json').read_text())
    flink_rest.checkpoints=captured
    timestamp=captured['latest']['completed']['latest_ack_timestamp']
    result=await observe_flink(flink_rest.url,now=timestamp/1000+3)
    assert result['checkpoints_completed']==51 and result['checkpoint_age_seconds']==3
    assert result['last_checkpoint_at']=='2026-11-06T07:28:31.940000+00:00'
    assert 'PRIVATE_CHECKPOINT_PATH' not in json.dumps(result)
