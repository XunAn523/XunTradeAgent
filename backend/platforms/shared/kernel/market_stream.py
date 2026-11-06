"""One partition identity for a tenant's provider/instrument/timeframe series."""
import json
from uuid import UUID

MARKET_EVENTS=frozenset({'market.raw.normalized.v1','market.bar.closed.v1'})


def market_stream_key(tenant_id,event_type,payload):
    if event_type not in MARKET_EVENTS:
        return None
    if not isinstance(payload,dict):
        raise ValueError('market payload must be an object')
    bar=payload.get('bar') if event_type=='market.raw.normalized.v1' else payload
    if not isinstance(bar,dict):
        raise ValueError('market event has no canonical scope')
    source=bar.get('source') if event_type=='market.raw.normalized.v1' else bar
    if not isinstance(source,dict):
        raise ValueError('market event has no source')
    scope=[str(UUID(str(tenant_id))),source.get('provider_id'),bar.get('instrument_id'),bar.get('timeframe')]
    for item in scope:
        if not isinstance(item,str) or not item.strip() or len(item)>160 or '\0' in item:
            raise ValueError('invalid market series scope')
        item.encode('utf-8')
    return 'market-series-v1:'+json.dumps(scope,ensure_ascii=False,separators=(',',':'))
