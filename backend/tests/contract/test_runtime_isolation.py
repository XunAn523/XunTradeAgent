import copy,json
from types import SimpleNamespace
import pytest
from scripts.runtime_isolation import deny_validation_resources,deny_validation_endpoint,verify_runtime
from scripts.host_bootstrap import wait_docker

def registered(tmp_path):
    root=tmp_path/'deployments';folder=root/'owned';folder.mkdir(parents=True)
    resource={'id':'a'*64,'name':'runtime-pg','image_id':'sha256:fixed','labels':{'owner':'runtime'},
        'mounts':[{'Type':'volume','Name':'retained-data','Destination':'/var/lib/data'}],
        'ports':[{'host':'127.0.0.1','port':55437,'container_port':5432}]}
    manifest={'purpose':'runtime','network':{'id':'n'*64,'name':'runtime-net','labels':{'owner':'runtime'}},'resources':{'postgres':resource}}
    (folder/'runtime-manifest.json').write_text(json.dumps(manifest));return root,manifest

@pytest.mark.parametrize('data',[{'services':{'postgres':'a'*64}},{'network':'runtime-net'},{'resources':{'pg':{'id':'new','mounts':[{'Type':'volume','Name':'retained-data','Destination':'/other'}]}}}])
def test_test_runner_refuses_retained_ids_networks_and_volumes(tmp_path,data):
    root,_=registered(tmp_path)
    with pytest.raises(ValueError,match='RUNTIME_'):deny_validation_resources(data,root)

@pytest.mark.parametrize('url',['postgresql://user:NEVER_ECHO@localhost:55437/xuntradeagent_test_copy','127.0.0.1:55437','redis://[::1]:55437/0','postgresql://user:pass@runtime-pg:5432/db'])
def test_runtime_endpoint_is_denied_before_admin_connection(tmp_path,url):
    root,_=registered(tmp_path)
    with pytest.raises(ValueError,match='RUNTIME_ENDPOINT') as error:deny_validation_endpoint(url,root)
    assert 'NEVER_ECHO' not in str(error.value)
    deny_validation_endpoint('postgresql://user:pass@127.0.0.1:55888/xuntradeagent_test_new',root)

@pytest.mark.parametrize('changed',['network','mount','port','image','restart','stopped','none'])
def test_runtime_identity_and_single_network_are_verified(tmp_path,changed):
    _,manifest=registered(tmp_path);r=manifest['resources']['postgres']
    row={'Id':r['id'],'Image':r['image_id'],'Config':{'Labels':r['labels']},'State':{'Running':True},'Mounts':copy.deepcopy(r['mounts']),
        'NetworkSettings':{'Networks':{'runtime-net':{}}},'HostConfig':{'PortBindings':{'5432/tcp':[{'HostIp':'127.0.0.1','HostPort':'55437'}]},'RestartPolicy':{'Name':'unless-stopped'}}}
    if changed=='network':row['NetworkSettings']['Networks']['test-net']={}
    if changed=='mount':row['Mounts'][0]['Name']='foreign'
    if changed=='port':row['HostConfig']['PortBindings']['5432/tcp'][0]['HostIp']='0.0.0.0'
    if changed=='image':row['Image']='other'
    if changed=='restart':row['HostConfig']['RestartPolicy']['Name']='no'
    if changed=='stopped':row['State']['Running']=False
    def inspector(kind,identifier):return {'Id':'n'*64,'Name':'runtime-net','Labels':{'owner':'runtime'}} if kind=='network' else row
    if changed=='none':assert verify_runtime(manifest,inspector=inspector)==manifest
    else:
        with pytest.raises(ValueError,match='RUNTIME_'):verify_runtime(manifest,inspector=inspector)

def test_docker_logon_wait_is_bounded_and_starts_desktop_once():
    elapsed=[0];calls=[]
    def run(args,**kwargs):
        calls.append(args);return SimpleNamespace(returncode=0 if args[1]=='desktop' or elapsed[0]>=4 else 1,stdout=b'linux' if elapsed[0]>=4 else b'')
    wait_docker(10,run=run,sleep=lambda s:elapsed.__setitem__(0,elapsed[0]+s),clock=lambda:elapsed[0])
    assert sum(args[1]=='desktop' for args in calls)==1
    elapsed[0]=0
    with pytest.raises(TimeoutError):wait_docker(3,run=lambda *a,**k:SimpleNamespace(returncode=1,stdout=b''),sleep=lambda s:elapsed.__setitem__(0,elapsed[0]+s),clock=lambda:elapsed[0])
