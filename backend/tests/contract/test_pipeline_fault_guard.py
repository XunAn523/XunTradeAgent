import json

import pytest

from tests.pipeline_fault_worker import configuration,write_marker


def test_fault_driver_refuses_non_ci_before_opening_any_service(monkeypatch):
    monkeypatch.delenv('GITHUB_ACTIONS',raising=False)
    with pytest.raises(RuntimeError,match='dedicated isolated CI'):configuration()


@pytest.mark.parametrize('failure',['database','broker','marker','mode'])
def test_fault_driver_rejects_out_of_scope_targets(monkeypatch,tmp_path,failure):
    from tests import pipeline_fault_worker as module
    monkeypatch.setattr(module,'MARKER_ROOT',tmp_path/'owned')
    settings={'GITHUB_ACTIONS':'true','XUNTRADE_TEST_PIPELINE_REQUIRED':'1','XUNTRADE_TEST_KAFKA_ISOLATED':'1',
        'DATABASE_URL':'postgresql://test-only@127.0.0.1:55432/xuntradeagent_test_guard',
        'KAFKA_BOOTSTRAP_SERVERS':'127.0.0.1:19096','XUNTRADE_TEST_FAULT_MARKER':str(tmp_path/'owned/marker.json'),
        'XUNTRADE_TEST_FAULT_BAR':'2026-02-26T01:30:00+00:00','XUNTRADE_TEST_FAULT_MODE':'claim-before-send'}
    for key,value in settings.items():monkeypatch.setenv(key,value)
    assert configuration()['mode']=='claim-before-send'
    key,value={'database':('DATABASE_URL','postgresql://test-only@127.0.0.1:55432/original_application'),
        'broker':('KAFKA_BOOTSTRAP_SERVERS','private.invalid:9092'),'marker':('XUNTRADE_TEST_FAULT_MARKER',str(tmp_path/'outside.json')),
        'mode':('XUNTRADE_TEST_FAULT_MODE','unknown')}[failure]
    monkeypatch.setenv(key,value)
    with pytest.raises(RuntimeError):configuration()


def test_fault_marker_is_write_once_and_cannot_publish_a_lease_token(tmp_path):
    path=tmp_path/'marker.json'
    with pytest.raises(ValueError):write_marker(path,point='controlled',lease_token='must-not-publish')
    assert not path.exists()
    write_marker(path,point='controlled',event_id='controlled-test-event')
    assert json.loads(path.read_text())=={'point':'controlled','event_id':'controlled-test-event'}
    with pytest.raises(FileExistsError):write_marker(path,point='rewritten')
