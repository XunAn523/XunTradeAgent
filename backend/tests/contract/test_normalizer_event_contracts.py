import base64
from copy import deepcopy
import hashlib
from uuid import uuid4

import pytest

from platforms.shared.kernel.events import EventEnvelope
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from tests.contract.test_factor_event_contracts import validate,jsonschema
from tests.market_consumer_support import bar


def test_actual_canonical_dto_with_derived_timeframe_roundtrips_raw_schema():
    value=bar().to_dict()
    assert 'derived_from_timeframe' in value
    event=EventEnvelope.create('market.raw.normalized.v1',{'ingestion_batch_id':str(uuid4()),'asset_class':'EQUITY','bar':value},
        dedup_key='controlled-canonical-dto',tenant_id=LOCAL_TENANT_ID).to_dict()
    validate(event)
    changed=deepcopy(event);changed['payload']['bar']['unexpected']=True
    with pytest.raises(jsonschema.ValidationError):validate(changed)


def test_rejection_contract_preserves_exact_bytes_or_explicitly_missing_evidence():
    raw=b'controlled invalid \xff'
    payload={'reason_code':'INVALID_UTF8','source_topic':'market.raw.normalized.v1','input_encoding':'BASE64_RAW',
        'input_bytes':len(raw),'input_sha256':hashlib.sha256(raw).hexdigest(),'input_retained':True,'input_base64':base64.b64encode(raw).decode()}
    event=EventEnvelope.create('market.raw.rejected.v1',payload,dedup_key='controlled-rejection').to_dict()
    event.pop('tenant_id')  # The Java producer omits an unknown tenant; it never assigns the local tenant.
    validate(event)
    for field,value in (('input_base64',None),('input_bytes',262145),('reason_code','IGNORED')):
        changed=deepcopy(event);changed['payload'][field]=value
        with pytest.raises(jsonschema.ValidationError):validate(changed)
    event['payload'].update(reason_code='INPUT_TOO_LARGE',input_bytes=262145,input_retained=False,input_base64=None)
    validate(event)
