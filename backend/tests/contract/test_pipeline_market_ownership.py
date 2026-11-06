import json

import pytest

from tests.pipeline_market_services import IsolatedMarketServices,OwnedPostgresService


def test_market_services_never_start_outside_the_dedicated_ci(tmp_path,monkeypatch):
    monkeypatch.delenv('GITHUB_ACTIONS',raising=False)
    monkeypatch.setenv('XUNTRADE_TEST_PIPELINE_REQUIRED','1')
    with pytest.raises(RuntimeError,match='dedicated isolated CI'):IsolatedMarketServices(tmp_path)


@pytest.mark.parametrize('operation',['pause','unpause','close'])
def test_changed_market_service_identity_never_changes_a_container(tmp_path,monkeypatch,operation):
    from tests import pipeline_market_services as module
    monkeypatch.setenv('GITHUB_ACTIONS','true');monkeypatch.setenv('XUNTRADE_TEST_PIPELINE_REQUIRED','1')
    service=IsolatedMarketServices(tmp_path)
    service.containers=[('kafka','owned-before-change')]
    calls=[]
    def inspect(*args,**kwargs):
        calls.append(args)
        assert args==('docker','inspect','owned-before-change')
        return json.dumps([{'Config':{'Labels':{'xuntrade.validation-token':'foreign'}}}])
    monkeypatch.setattr(module,'command',inspect)
    with pytest.raises(RuntimeError):
        if operation=='close':service.close()
        else:getattr(service,operation)('kafka')
    assert len(calls)==1


def test_postgres_outage_refuses_non_ci_or_missing_service_identity(monkeypatch):
    monkeypatch.delenv('GITHUB_ACTIONS',raising=False)
    with pytest.raises(RuntimeError,match='dedicated isolated CI'):OwnedPostgresService()
    monkeypatch.setenv('GITHUB_ACTIONS','true');monkeypatch.setenv('XUNTRADE_TEST_PIPELINE_REQUIRED','1')
    monkeypatch.delenv('XUNTRADE_TEST_POSTGRES_CONTAINER',raising=False)
    with pytest.raises(RuntimeError,match='explicit CI service identity'):OwnedPostgresService()


@pytest.mark.parametrize('changed',['id','run','database','port'])
def test_postgres_outage_checks_identity_label_database_and_port_before_pause(monkeypatch,changed):
    from tests import pipeline_market_services as module
    identifier='a'*64
    monkeypatch.setenv('GITHUB_ACTIONS','true');monkeypatch.setenv('XUNTRADE_TEST_PIPELINE_REQUIRED','1')
    monkeypatch.setenv('XUNTRADE_TEST_POSTGRES_CONTAINER',identifier);monkeypatch.setenv('GITHUB_RUN_ID','12345')
    details={'Id':identifier,'Config':{'Labels':{'xuntrade.validation-run':'12345'},
        'Env':['POSTGRES_DB=xuntradeagent_test_pipeline']},'HostConfig':{'PortBindings':{'5432/tcp':[{'HostPort':'55432'}]}},
        'State':{'Paused':True}}
    service=OwnedPostgresService()
    if changed=='id':details['Id']='b'*64
    elif changed=='run':details['Config']['Labels']['xuntrade.validation-run']='another-run'
    elif changed=='database':details['Config']['Env']=['POSTGRES_DB=original_application']
    else:details['HostConfig']['PortBindings']['5432/tcp'][0]['HostPort']='5432'
    calls=[]
    def inspect(*args,**kwargs):
        calls.append(args)
        assert args==('docker','inspect',identifier)
        return json.dumps([details])
    monkeypatch.setattr(module,'command',inspect)
    with pytest.raises(RuntimeError,match='ownership changed'):service.pause()
    assert len(calls)==1
