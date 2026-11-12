"""Bounded JSON-only Redis business caches with explicit scopes and expiry."""
import hashlib
import json
import os
from platforms.shared.kernel.errors import DataHubError


class CacheUnavailable(DataHubError):
    code='CACHE_UNAVAILABLE'
    status_code=503


class RedisJsonCache:
    def __init__(self,url,namespace,*,client=None,max_bytes=8*1024*1024):
        from redis.asyncio import Redis
        self.client=client or Redis.from_url(url,socket_connect_timeout=2,socket_timeout=2,
            max_connections=16,retry_on_timeout=False)
        self.namespace=namespace
        self.max_bytes=max_bytes

    @classmethod
    def configured(cls,namespace):
        if os.getenv('XUNTRADE_STACK_PROFILE','legacy').casefold()!='unified': return None
        return cls(os.environ['REDIS_URL'],namespace)

    def key(self,identity):
        raw=json.dumps(identity,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False)
        from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
        return 'xun:cache:v1:'+LOCAL_TENANT_ID+':'+self.namespace+':'+hashlib.sha256(raw.encode()).hexdigest()

    async def get(self,identity):
        from redis.exceptions import RedisError
        try: raw=await self.client.get(self.key(identity))
        except RedisError as error: raise CacheUnavailable('Redis cache is unavailable') from error
        if raw is None:return None
        if len(raw)>self.max_bytes:raise CacheUnavailable('Cached value exceeds its read budget')
        try:return json.loads(raw)
        except (ValueError,UnicodeError) as error:raise CacheUnavailable('Cached value is invalid') from error

    async def set(self,identity,value,ttl):
        from redis.exceptions import RedisError
        if not 0<ttl<=86400:raise ValueError('Cache TTL must be between 0 and 86400 seconds')
        raw=json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()
        if len(raw)>self.max_bytes:return False  # Durable authority remains usable for large evidence.
        try:await self.client.set(self.key(identity),raw,px=max(1,int(ttl*1000)))
        except RedisError as error:raise CacheUnavailable('Redis cache is unavailable') from error
        return True

    async def close(self):await self.client.aclose()
