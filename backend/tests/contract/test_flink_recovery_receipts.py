"""A failed restore is not an instruction to submit another job every tick."""
import hashlib,json
import httpx
import pytest
from scripts.host_guardian import write,read
from scripts.flink_checkpoint_guard import reconcile


def configured(tmp_path):
    jar=tmp_path/'normalizer.jar';jar.write_bytes(b'fixed-test-jar')
    return {'jar':str(jar),'jar_sha256':hashlib.sha256(jar.read_bytes()).hexdigest(),'job_id':'1'*32,
        'job_name':'normalizer','checkpoint_prefix':'file:/checkpoints/','program_args':[]}


@pytest.mark.parametrize('failure',['http','lost_ack'])
def test_restore_failure_or_unknown_ack_consumes_one_durable_attempt(tmp_path,failure):
    config=configured(tmp_path);write(tmp_path/'flink-checkpoint.json',{'job_id':config['job_id'],
        'jar_sha256':config['jar_sha256'],'external_path':'file:/checkpoints/job/chk-9','checkpoint_id':9})
    submitted=[]
    def handle(request):
        if request.url.path=='/jobs/overview':return httpx.Response(200,json={'jobs':[]})
        if request.url.path=='/jars/upload':return httpx.Response(200,json={'filename':'normalizer.jar'})
        submitted.append(json.loads(request.content))
        if failure=='lost_ack':raise httpx.ReadTimeout('controlled lost ack')
        return httpx.Response(500,json={'errors':['controlled missing checkpoint']})
    with httpx.Client(base_url='http://test',transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(httpx.HTTPError):reconcile(config,{'CLICKHOUSE_PASSWORD':'private'},tmp_path,client=client)
        for _ in range(3):
            with pytest.raises(ValueError,match='already submitted'):reconcile(config,{'CLICKHOUSE_PASSWORD':'private'},tmp_path,client=client)
    assert len(submitted)==1 and len(submitted[0]['jobId'])==32
    attempts=list((tmp_path/'flink-restore-attempts').glob('*.json'));assert len(attempts)==1
    assert read(attempts[0])['state']=='SUBMITTING' and 'private' not in attempts[0].read_text()


def test_pinned_savepoint_survives_checkpoint_gc_and_restores_exactly(tmp_path):
    config=configured(tmp_path)|{'savepoint_directory':'file:/retained/savepoints/'}
    running=True;trigger=None;calls=[]
    def handle(request):
        nonlocal trigger
        calls.append(request)
        if request.url.path=='/jobs/overview':return httpx.Response(200,json={'jobs':[{'jid':config['job_id'],'name':'normalizer','state':'RUNNING'}] if running else []})
        if request.url.path.endswith('/checkpoints'):return httpx.Response(200,json={'latest':{'completed':{'status':'COMPLETED'}}})
        if request.method=='POST' and request.url.path.endswith('/savepoints'):
            value=json.loads(request.content);trigger=value['triggerId']
            assert value['cancel-job'] is False and value['formatType']=='CANONICAL'
            return httpx.Response(202,json={'request-id':trigger})
        if '/savepoints/' in request.url.path:return httpx.Response(200,json={'status':{'id':'COMPLETED'},'operation':{'location':'file:/retained/savepoints/savepoint-1'}})
        if request.url.path=='/jars/upload':return httpx.Response(200,json={'filename':'normalizer.jar'})
        assert json.loads(request.content)['savepointPath']=='file:/retained/savepoints/savepoint-1'
        return httpx.Response(200,json={'jobid':json.loads(request.content)['jobId']})
    with httpx.Client(base_url='http://test',transport=httpx.MockTransport(handle)) as client:
        assert reconcile(config,{},tmp_path,client=client)=='RUNNING'
        assert not (tmp_path/'flink-checkpoint.json').exists()  # no ordinary GC-able checkpoint fallback
        assert reconcile(config,{},tmp_path,client=client)=='RUNNING'
        point=read(tmp_path/'flink-checkpoint.json');assert point['kind']=='SAVEPOINT'
        assert reconcile(config,{},tmp_path,client=client)=='RUNNING'
        assert sum(r.method=='POST' and r.url.path.endswith('/savepoints') for r in calls)==1
        running=False
        assert reconcile(config,{'CLICKHOUSE_PASSWORD':'private'},tmp_path,client=client)=='RESTORED'
        assert read(tmp_path/'flink-checkpoint.json')['restored_from_job_id']==config['job_id']


def test_lost_savepoint_ack_polls_known_trigger_without_second_submission(tmp_path):
    config=configured(tmp_path)|{'savepoint_directory':'file:/retained/'};posts=[]
    def handle(request):
        if request.url.path=='/jobs/overview':return httpx.Response(200,json={'jobs':[{'jid':config['job_id'],'name':'normalizer','state':'RUNNING'}]})
        if request.url.path.endswith('/checkpoints'):return httpx.Response(200,json={'latest':{'completed':{'status':'COMPLETED'}}})
        if request.method=='POST':
            posts.append(json.loads(request.content));raise httpx.ReadTimeout('controlled lost response')
        assert request.url.path.endswith(posts[0]['triggerId'])
        return httpx.Response(200,json={'status':{'id':'IN_PROGRESS'}})
    with httpx.Client(base_url='http://test',transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(httpx.HTTPError):reconcile(config,{},tmp_path,client=client)
        assert reconcile(config,{},tmp_path,client=client)=='RUNNING'
        assert len(posts)==1


def test_savepoint_waits_for_first_completed_checkpoint_of_restarted_tasks(tmp_path):
    config=configured(tmp_path)|{'savepoint_directory':'file:/retained/'}
    def handle(request):
        assert request.method=='GET'
        if request.url.path=='/jobs/overview':return httpx.Response(200,json={'jobs':[{'jid':config['job_id'],'name':'normalizer','state':'RUNNING'}]})
        return httpx.Response(200,json={'latest':{}})
    with httpx.Client(base_url='http://test',transport=httpx.MockTransport(handle)) as client:
        assert reconcile(config,{},tmp_path,client=client)=='RECOVERING'
    assert not list(tmp_path.glob('flink-savepoint-*.json'))
