import json

import pytest

from tests.pipeline_market_services import IsolatedMarketServices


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
