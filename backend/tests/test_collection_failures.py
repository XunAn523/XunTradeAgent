from datetime import datetime,timezone
from urllib.error import HTTPError,URLError
from email.message import Message
import json
import pytest
from platforms.shared.kernel.collection_failures import diagnostic,retry_after,retry_delay
from platforms.shared.kernel.errors import ProviderUnavailableError,UpstreamSchemaInvalidError


def test_local_deferral_backs_off_without_inflating_real_failures():
    local = {"deferred": True, "reason": "LOCAL_RATE_LIMIT"}
    values = [retry_delay("fixed", 0, local, deliveries=n) for n in range(1, 6)]
    assert values == sorted(set(values))
    assert retry_delay("fixed", 1, {}, deliveries=20) == retry_delay("fixed", 1, {})
    assert 120 <= retry_delay("fixed", 0, dict(local, retry_after_seconds=120), deliveries=1) < 121
    assert retry_delay("fixed", 0, dict(local, retry_after_seconds=7200), deliveries=100) == 3600

def test_wrapped_http_diagnostics_preserve_status_and_retry_after_without_secrets():
    headers=Message();headers['Retry-After']='120';headers['Authorization']='Bearer private-secret'
    underlying=HTTPError('https://private-user:private-secret@host.invalid/path?key=private-secret',429,'private-secret',headers,None)
    error=ProviderUnavailableError('private-secret raw response body',details={'body':'private-secret','url':'private-secret'})
    error.__cause__=underlying
    result=diagnostic(error)
    assert result['http_status']==429 and result['retry_after_seconds']==120 and result['retryable']
    assert 'private-secret' not in json.dumps(result)
    assert retry_delay('fixed-task',1,result)>=120

@pytest.mark.parametrize('status,retryable',[(400,False),(401,False),(403,False),(404,False),(408,True),(429,True),(500,True),(503,True)])
def test_http_failures_are_classified(status,retryable):
    assert diagnostic(HTTPError('https://host.invalid',status,'private',None,None))['retryable']==retryable

def test_local_cooldown_is_not_an_upstream_failure_and_network_timeout_is_distinct():
    error=ProviderUnavailableError('private',details={'stage':'provider_budget','reason':'CIRCUIT_OPEN','retry_after_seconds':60})
    result=diagnostic(error)
    assert result['deferred'] and retry_delay('task',0,result)>=60
    assert diagnostic(URLError(TimeoutError('private')))['reason']=='NETWORK_TIMEOUT'
    assert not diagnostic(UpstreamSchemaInvalidError('private'))['retryable']

def test_retry_budget_is_finite_deterministic_and_date_header_is_supported():
    values=[retry_delay('one',failure,{}) for failure in range(1,9)]
    assert values==[retry_delay('one',failure,{}) for failure in range(1,9)]
    assert all(0<value<=3600 for value in values) and values[0]<values[-1]
    assert retry_after('Sat, 14 Nov 2026 12:01:00 GMT',now=datetime(2026,11,14,12,tzinfo=timezone.utc))==60
    assert retry_after('nan') is None and retry_after('inf') is None

def test_network_failure_details_distinguish_dns_disconnect_and_certificate():
    import socket,ssl
    from http.client import RemoteDisconnected
    assert diagnostic(URLError(socket.gaierror(-2,'private')))['reason']=='DNS_FAILURE'
    assert diagnostic(RemoteDisconnected('private'))['reason']=='REMOTE_DISCONNECT'
    assert diagnostic(ConnectionRefusedError('private'))['reason']=='CONNECTION_REFUSED'
    detail=diagnostic(URLError(ssl.SSLCertVerificationError('private')))
    assert detail['reason']=='TLS_CERTIFICATE' and not detail['retryable']

async def test_certificate_failure_does_not_retry_or_disable_verification(monkeypatch):
    import ssl
    from platforms.data_hub.adapters.providers.eastmoney_public.client import EastMoneyHttpClient
    calls=[]
    def fail(request,**kwargs):calls.append(request);raise ssl.SSLCertVerificationError('private certificate detail')
    monkeypatch.setattr('platforms.data_hub.adapters.providers.eastmoney_public.client.urlopen',fail)
    with pytest.raises(ProviderUnavailableError) as caught:await EastMoneyHttpClient().fetch_kline({'secid':'controlled'})
    assert len(calls)==1 and diagnostic(caught.value)['reason']=='TLS_CERTIFICATE'

def test_local_storage_reference_failure_is_not_reported_as_provider_outage():
    import asyncpg
    error=asyncpg.ForeignKeyViolationError('private database record')
    error.constraint_name='ingestion_watermarks_instrument_id_fkey'
    result=diagnostic(error)
    assert result['stage']=='persist' and result['reason']=='STORAGE_REFERENCE_MISSING' and not result['retryable']
    assert result['constraint']=='ingestion_watermarks_instrument_id_fkey' and 'private' not in json.dumps(result)
