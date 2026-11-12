"""One Redis operation per complete indicator vector, never per replay bar."""
import hashlib
import json
import os

from platforms.shared.adapters.cache import CacheUnavailable


class IndicatorVectorCache:
    def __init__(self,bars):
        self.url=os.environ['REDIS_URL']
        self.input_hash=hashlib.sha256(json.dumps(bars,sort_keys=True,default=str,separators=(',',':'),allow_nan=False).encode()).hexdigest()

    def key(self,indicator):
        from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
        return 'xun:cache:v1:'+LOCAL_TENANT_ID+':indicator:user-strategy-evaluator-v2:'+self.input_hash+':'+str(indicator[0])+':'+str(indicator[1])

    def get(self,indicator):
        import redis
        try:
            with redis.Redis.from_url(self.url,socket_connect_timeout=2,socket_timeout=2) as client:
                value=client.get(self.key(indicator))
                if value is None:return None
                if len(value)>8*1024*1024:raise CacheUnavailable('Indicator cache exceeds its read budget')
                return json.loads(value)
        except redis.RedisError as error:raise CacheUnavailable('Indicator Redis is unavailable') from error

    def set(self,indicator,value):
        import redis
        raw=json.dumps(value,allow_nan=False,separators=(',',':')).encode()
        if len(raw)>8*1024*1024:return
        try:
            with redis.Redis.from_url(self.url,socket_connect_timeout=2,socket_timeout=2) as client:
                client.set(self.key(indicator),raw,ex=300)
        except redis.RedisError as error:raise CacheUnavailable('Indicator Redis is unavailable') from error


def configured_indicator_cache(bars):
    return IndicatorVectorCache(bars) if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified' else None
