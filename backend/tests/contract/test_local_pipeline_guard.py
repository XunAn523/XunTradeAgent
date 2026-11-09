import json
from pathlib import Path
import pytest
from tests import local_pipeline_guard as guard

def laboratory(tmp_path,monkeypatch):
    token='a'*32;directory=tmp_path/token;directory.mkdir()
    monkeypatch.setattr(guard,'ROOT',tmp_path)
    records={k:{'id':k,'container_port':p} for k,p in [('postgres','5432'),('kafka','19194'),('clickhouse','8123')]}
    data={'version':'local-pipeline.v1','token':token,'ports':guard.PORTS,'network_id':'network',
          'network_name':'owned','database':'xuntradeagent_test_'+token,'services':records}
    details={'network':{'Id':'network','Labels':{'xuntrade.local-run':token}}}
    for kind,r in records.items():
        details[kind]={'Id':kind,'Config':{'Labels':{'xuntrade.local-run':token,'xuntrade.local-service':kind},
            'Env':['POSTGRES_DB='+data['database']]},'HostConfig':{'PortBindings':{r['container_port']+'/tcp':[
                {'HostIp':'127.0.0.1','HostPort':str(guard.PORTS[kind])}]}},'NetworkSettings':{'Networks':{'owned':{}}}}
    path=directory/'manifest.json';path.write_text(json.dumps(data));monkeypatch.setenv('XUNTRADE_LOCAL_PIPELINE_MANIFEST',str(path))
    monkeypatch.delenv('GITHUB_ACTIONS',raising=False);monkeypatch.setattr(guard,'inspect',lambda kind,identifier:details[identifier])
    return data,details,path

@pytest.mark.parametrize('change',['network-label','container-label','container-id','port','network','database'])
def test_local_manifest_refuses_foreign_or_changed_resources(tmp_path,monkeypatch,change):
    data,d,path=laboratory(tmp_path,monkeypatch);assert guard.local_manifest()==data
    if change=='network-label':d['network']['Labels']['xuntrade.local-run']='foreign'
    elif change=='container-label':d['postgres']['Config']['Labels']['xuntrade.local-run']='foreign'
    elif change=='container-id':d['postgres']['Id']='foreign'
    elif change=='port':d['postgres']['HostConfig']['PortBindings']['5432/tcp'][0]['HostPort']='5432'
    elif change=='network':d['postgres']['NetworkSettings']['Networks']={'production':{}}
    else:d['postgres']['Config']['Env']=['POSTGRES_DB=production']
    with pytest.raises(RuntimeError):guard.local_manifest()

def test_no_fake_ci_and_only_owned_database_port_and_broker(tmp_path,monkeypatch):
    data,_,_=laboratory(tmp_path,monkeypatch);assert guard.require_pipeline()==data
    url='postgresql://postgres:test-only@127.0.0.1:55832/xuntradeagent_test_'+'b'*32
    assert guard.validate_targets(url,'127.0.0.1:19196')
    for database,broker in [(url.replace(':55832',':5432'),'127.0.0.1:19196'),(url,'127.0.0.1:19094'),
                           (url.replace('xuntradeagent_test_'+'b'*32,'production'),'127.0.0.1:19196')]:
        with pytest.raises(RuntimeError):guard.validate_targets(database,broker)
    monkeypatch.setenv('GITHUB_ACTIONS','true')
    with pytest.raises(RuntimeError,match='impersonate'):guard.require_pipeline()

def test_outside_manifest_is_rejected_before_inspection(tmp_path,monkeypatch):
    monkeypatch.setenv('XUNTRADE_LOCAL_PIPELINE_MANIFEST',str(tmp_path/'manifest.json'))
    monkeypatch.setattr(guard,'ROOT',tmp_path/'owned')
    monkeypatch.setattr(guard,'inspect',lambda *_:pytest.fail('must not inspect foreign resources'))
    with pytest.raises(RuntimeError):guard.local_manifest()
