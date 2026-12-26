"""Bounded, credential-free collection diagnostics and retry policy."""
from datetime import datetime,timezone
from email.utils import parsedate_to_datetime
import hashlib,math,re
import socket,ssl
from http.client import RemoteDisconnected
from urllib.error import HTTPError,URLError


def retry_after(value,*,now=None):
    if value is None:return None
    try:seconds=float(value)
    except (TypeError,ValueError):
        try:
            date=parsedate_to_datetime(str(value))
            if date.tzinfo is None:return None
            seconds=(date-(now or datetime.now(timezone.utc))).total_seconds()
        except (TypeError,ValueError,OverflowError):return None
    return min(3600,max(0,seconds)) if math.isfinite(seconds) else None


def network_reason(error):
    cause=error.reason if isinstance(error,URLError) and isinstance(error.reason,BaseException) else error
    if isinstance(cause,ssl.SSLCertVerificationError):return 'TLS_CERTIFICATE'
    if isinstance(cause,ssl.SSLError):return 'TLS_FAILURE'
    if isinstance(cause,socket.gaierror):return 'DNS_FAILURE'
    if isinstance(cause,TimeoutError):return 'NETWORK_TIMEOUT'
    if isinstance(cause,RemoteDisconnected):return 'REMOTE_DISCONNECT'
    if isinstance(cause,ConnectionRefusedError):return 'CONNECTION_REFUSED'
    if isinstance(cause,ConnectionResetError):return 'CONNECTION_RESET'
    return 'NETWORK_ERROR'


def diagnostic(error):
    """Never serialize exception messages, response bodies, headers, paths or URLs."""
    result={'error_class':type(error).__name__[:80],'reason':'PROVIDER_UNAVAILABLE','stage':'collection','retryable':True,'deferred':False}
    permanent={'ProviderNotEnabledError','UnknownInstrumentMappingError','TimeframeNotSupportedError',
        'MarketDataKindNotSupportedError','HistoryRangeNotAvailableError','InvalidMarketDataError','UpstreamSchemaInvalidError',
        'ValueError','KeyError','TypeError'}
    if type(error).__name__ in permanent:
        result.update(reason='INVALID_SOURCE_CONTRACT',retryable=False)
    current=error;seen=set()
    reasons={'CIRCUIT_OPEN','LOCAL_RATE_LIMIT','LOCAL_CONCURRENCY','HTTP_STATUS','NETWORK_TIMEOUT',
        'NETWORK_ERROR','DNS_FAILURE','TLS_CERTIFICATE','TLS_FAILURE','REMOTE_DISCONNECT','CONNECTION_REFUSED','CONNECTION_RESET',
        'EMPTY_RESPONSE','RESPONSE_TOO_LARGE','INVALID_UTF8','INVALID_JSON'}
    stages={'provider_budget','upstream_http','decode','collection'}
    for _ in range(10):
        if current is None or id(current) in seen:break
        seen.add(id(current))
        storage_reasons={'ForeignKeyViolationError':'STORAGE_REFERENCE_MISSING','CheckViolationError':'STORAGE_CONTRACT_INVALID',
            'NotNullViolationError':'STORAGE_CONTRACT_INVALID','InsufficientPrivilegeError':'STORAGE_PERMISSION',
            'UndefinedTableError':'STORAGE_SCHEMA_MISSING','UndefinedColumnError':'STORAGE_SCHEMA_MISSING'}
        if type(current).__name__ in storage_reasons:
            result.update(reason=storage_reasons[type(current).__name__],stage='persist',retryable=False)
            constraint=vars(current).get('constraint_name')
            if isinstance(constraint,str) and re.fullmatch('[A-Za-z_][A-Za-z0-9_]{0,119}',constraint):result['constraint']=constraint
        detail=vars(current).get('details',{})
        if isinstance(detail,dict):
            if detail.get('reason') in reasons:result['reason']=detail['reason']
            if detail.get('stage') in stages:result['stage']=detail['stage']
            status=detail.get('http_status')
            if type(status) is int and 100<=status<=599:result['http_status']=status
            delay=retry_after(detail.get('retry_after_seconds'))
            if delay is not None:result['retry_after_seconds']=max(delay,result.get('retry_after_seconds',0))
        if isinstance(current,HTTPError):
            result.update(stage='upstream_http',reason='HTTP_STATUS')
            if type(current.code) is int and 100<=current.code<=599:result['http_status']=current.code
            delay=retry_after(current.headers.get('Retry-After') if current.headers else None)
            if delay is not None:result['retry_after_seconds']=max(delay,result.get('retry_after_seconds',0))
        elif isinstance(current,(URLError,OSError)):result.update(stage='upstream_http',reason=network_reason(current))
        current=current.__cause__ or current.__context__
    status=result.get('http_status')
    if status is not None:result['retryable']=status in {408,425,429} or status>=500
    if result['reason']=='TLS_CERTIFICATE':result['retryable']=False
    if result['stage']=='persist':result['retryable']=False
    if result['reason'] in {'CIRCUIT_OPEN','LOCAL_RATE_LIMIT','LOCAL_CONCURRENCY'}:
        result.update(retryable=True,deferred=True)
    return result


def retry_delay(identifier, failures, detail, *, deliveries=0):
    # Local cooldowns consume deliveries but must not consume provider failures.
    # An unavailable upstream still follows its own failure counter afterwards.
    attempt = max(deliveries - failures, 1) if detail.get('deferred') else failures
    base = min(300, 5 * 2**min(max(attempt - 1, 0), 6))
    jitter = int(hashlib.sha256(f'{identifier}:{attempt}'.encode()).hexdigest()[:8], 16) / 0xffffffff
    floor = retry_after(detail.get('retry_after_seconds')) or 0
    return min(3600, max(base, floor) + base * .2 * jitter)
