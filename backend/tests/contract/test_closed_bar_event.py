import json

import pytest

from platforms.data_hub.domain.closed_bar_event import decode_event
from tests.market_consumer_support import message


@pytest.mark.parametrize('change',[
    {'schema_version':True},{'schema_version':2},{'event_type':'market.bar.closed.v2'},
    {'event_id':'not-a-uuid'},{'tenant_id':None},{'occurred_at':'2025-01-01T10:00:00'},{'occurred_at':1},
    {'dedup_key':'invalid\x00key'},{'dedup_key':'invalid\ud800'}, {'unknown':'field'},
])
def test_invalid_envelope_cannot_become_a_business_reference(change):
    body={**json.loads(message().value),**change}
    with pytest.raises(ValueError):
        decode_event(json.dumps(body).encode())


@pytest.mark.parametrize('change',[{'revision':True},{'revision':0},{'revision':1.5},{'data_profile_id':None},
    {'timeframe':'1w'},{'provider_id':'bad\x00provider'},{'open_time':'2025-01-01T10:00:00'},{'open_time':1}])
def test_invalid_fact_reference_rejects_before_a_history_query(change):
    body=json.loads(message().value)
    body['payload'].update(change)
    with pytest.raises(ValueError):
        decode_event(json.dumps(body).encode())


def test_duplicate_json_fields_and_over_budget_payload_are_rejected():
    original=message().value
    assert decode_event(original).payload.revision==1
    with pytest.raises(ValueError):
        decode_event(original[:-1]+b',"schema_version":1}')
    with pytest.raises(ValueError):
        decode_event(b' '*((256*1024)+1))
