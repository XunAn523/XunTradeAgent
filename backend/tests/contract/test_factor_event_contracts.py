"""F1 and historical notification schemas; run in the events CI job."""
from copy import deepcopy
import json
import os
from pathlib import Path
from uuid import uuid4

import pytest

if os.getenv('XUNTRADE_TEST_KAFKA_ISOLATED')=='1':
    import jsonschema
else:
    jsonschema=pytest.importorskip('jsonschema')
from referencing import Registry,Resource

from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.events import EventEnvelope


directory=Path(__file__).resolve().parents[2]/'proto/events'
schemas={path.name:json.loads(path.read_text(encoding='utf-8')) for path in directory.glob('*.json')}
registry=Registry()
for name,schema in schemas.items():
    resource=Resource.from_contents(schema)
    registry=registry.with_resource(schema['$id'],resource).with_resource('https://xuntradeagent.local/schemas/'+name,resource)


def validate(event):
    schema=schemas[event['event_type']+'.schema.json']
    jsonschema.Draft202012Validator.check_schema(schema)
    jsonschema.Draft202012Validator(schema,registry=registry,format_checker=jsonschema.FormatChecker()).validate(event)


def publication():
    return {'factor_id':str(uuid4()),'revision':1,'formula_hash':'a'*64,'engine_id':'template_search_v1',
        'evaluator_version':'template-evaluator-v1','feature_hash':'b'*64,'operator_hash':'c'*64,
        'validation_report_id':str(uuid4()),'report_hash':'d'*64,'snapshot_hash':'e'*64,'selection_hash':'f'*64,
        'run_id':str(uuid4()),'publication_id':str(uuid4()),'channel':'RESEARCH'}


@pytest.mark.parametrize('change',[
    {'schema_version':2},{'payload':{'channel':'PAPER'}},{'payload':{'revision':0}},
    {'payload':{'engine_id':'alpha_master_rl_v1'}},{'payload':{'feature_hash':'bad'}},
    {'payload':{'validation_report_id':None}},{'payload':{'unexpected':True}},
])
def test_f1_publication_rejects_unsupported_or_incomplete_proof(change):
    event=EventEnvelope.create('factor.revision.published.v1',publication(),dedup_key='fixture',tenant_id=LOCAL_TENANT_ID).to_dict()
    validate(event)
    changed=deepcopy(event)
    if 'payload' in change:
        changed['payload'].update(change['payload'])
    else:
        changed.update(change)
    with pytest.raises(jsonschema.ValidationError):
        validate(changed)


def test_notification_compatibility_and_registered_topics():
    for type_,payload in (
        ('factor.revision.published.v1',{'factor_id':str(uuid4()),'revision':1}),
        ('factor.revision.revoked.v1',{'factor_id':str(uuid4()),'reason':'historical catalog deletion'}),
        ('factor.revision.revoked.v1',{'factor_id':str(uuid4()),'revision':1,'channel':'RESEARCH','reason':'reviewed revocation'}),
        ('factor.mining.completed.v1',{'run_id':str(uuid4()),'snapshot_id':str(uuid4()),'registered':[]}),
        ('factor.run.completed.v1',{'factor_run_id':str(uuid4()),'snapshot_id':str(uuid4())}),
    ):
        validate(EventEnvelope.create(type_,payload,dedup_key='fixture',tenant_id=LOCAL_TENANT_ID).to_dict())
    compose=(directory.parents[2]/'infra/compose/compose.yaml').read_text(encoding='utf-8')
    for type_ in ('factor.mining.completed.v1','factor.revision.published.v1','factor.revision.revoked.v1','factor.run.completed.v1'):
        assert type_ in compose
