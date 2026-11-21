"""Verify a newly provisioned local laboratory, never infer ownership by port."""
import json
import os
from pathlib import Path
import re
import subprocess
from urllib.parse import urlsplit

ROOT=Path(__file__).resolve().parents[1]/'var/validation/local-pipeline'
PORTS={'postgres':55832,'kafka':19194,'clickhouse':18223,'flink':18081,
       'case-kafka':19196,'case-clickhouse':18224}

def inspect(kind,identifier):
    result=subprocess.run(['docker',kind,'inspect',identifier] if kind=='network' else ['docker','inspect',identifier],
        check=True,capture_output=True,text=True,timeout=15)
    return json.loads(result.stdout)[0]

def local_manifest():
    value=os.getenv('XUNTRADE_LOCAL_PIPELINE_MANIFEST')
    if not value:return None
    path=Path(value).resolve()
    if not path.is_relative_to(ROOT.resolve()) or path.name!='manifest.json' or path.stat().st_size>32768:
        raise RuntimeError('Local pipeline manifest is outside the owned evidence root')
    data=json.loads(path.read_text(encoding='utf-8'))
    from scripts.runtime_isolation import deny_validation_resources
    deny_validation_resources(data)
    if (data.get('version')!='local-pipeline.v1' or not re.fullmatch('[0-9a-f]{32}',data.get('token',''))
            or path.parent.name!=data['token'] or data.get('ports')!=PORTS):
        raise RuntimeError('Invalid local pipeline identity')
    network=inspect('network',data['network_id'])
    if network['Id']!=data['network_id'] or network.get('Labels',{}).get('xuntrade.local-run')!=data['token']:
        raise RuntimeError('Local pipeline network ownership changed')
    for kind,record in data['services'].items():verify_service(data,kind,record)
    if set(data['services'])!={'postgres','kafka','clickhouse'}:raise RuntimeError('Incomplete local laboratory')
    return data

def verify_service(data,kind,record):
    detail=inspect('container',record['id']);labels=detail.get('Config',{}).get('Labels') or {}
    ports=detail.get('HostConfig',{}).get('PortBindings',{}).get(record['container_port']+'/tcp') or []
    if (detail['Id']!=record['id'] or labels.get('xuntrade.local-run')!=data['token']
            or labels.get('xuntrade.local-service')!=kind
            or not any(p.get('HostIp')=='127.0.0.1' and p.get('HostPort')==str(PORTS[kind]) for p in ports)
            or data['network_name'] not in detail['NetworkSettings']['Networks']):
        raise RuntimeError('Local pipeline service ownership changed')
    if kind=='postgres' and 'POSTGRES_DB='+data['database'] not in detail['Config']['Env']:
        raise RuntimeError('Local PostgreSQL database identity changed')
    return detail

def require_pipeline():
    data=local_manifest()
    if data:
        if os.getenv('GITHUB_ACTIONS')=='true':raise RuntimeError('Local laboratory must not impersonate CI')
        return data
    if os.getenv('GITHUB_ACTIONS')!='true' or os.getenv('XUNTRADE_TEST_PIPELINE_REQUIRED')!='1':
        raise RuntimeError('Requires the dedicated isolated CI job or verified local laboratory')
    return None

def validate_targets(database,broker):
    data=local_manifest()
    if data is None:return False
    parsed=urlsplit(database)
    if (parsed.hostname!='127.0.0.1' or parsed.port!=PORTS['postgres']
            or not re.fullmatch('/xuntradeagent_test_[0-9a-f]{32}',parsed.path)
            or broker not in {f'127.0.0.1:{PORTS[k]}' for k in ('kafka','case-kafka')}):
        raise RuntimeError('Fault target is outside the owned local laboratory')
    return True

def container_endpoint(data,kind):
    """Use the private bridge inside Flink, loopback publications on the host."""
    if kind in data['services']:record=data['services'][kind]
    else:
        result=subprocess.run(['docker','ps','-q','--no-trunc','--filter','label=xuntrade.local-run='+data['token'],
            '--filter','label=xuntrade.local-service='+kind],check=True,capture_output=True,text=True,timeout=10)
        identifiers=result.stdout.split();
        if len(identifiers)!=1:raise RuntimeError('Expected exactly one owned case service')
        record={'id':identifiers[0],'container_port':str(PORTS[kind]) if kind.endswith('kafka') else '8123'}
    detail=verify_service(data,kind,record)
    return detail['Name'].lstrip('/')+(':'+str(9092) if kind.endswith('kafka') else ':8123')
