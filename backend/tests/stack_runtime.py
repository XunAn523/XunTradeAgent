"""Require an explicitly owned laboratory before infrastructure acceptance."""
import json,os,re,subprocess
from pathlib import Path


def owned_stack():
    import pytest
    path=os.getenv('XUNTRADE_TEST_STACK_MANIFEST','')
    if not path:pytest.skip('Set an owned XUNTRADE_TEST_STACK_MANIFEST')
    path=Path(path).resolve()
    assert path.is_relative_to((Path(__file__).resolve().parents[1]/'var/validation').resolve())
    data=json.loads(path.read_text(encoding='utf-8'))
    from scripts.runtime_isolation import deny_validation_resources
    deny_validation_resources(data)
    assert re.fullmatch('[0-9a-f]{32}',data['token'])
    for service in ('postgres','redis','coordination','kafka','clickhouse'):
        identifier=data['services'][service]
        row=json.loads(subprocess.check_output(['docker','inspect',identifier],text=True))[0]
        assert row['Config']['Labels']['xuntrade.stack-lab']==data['token']
        assert row['State']['Running']
        assert any(binding['HostIp']=='127.0.0.1' and int(binding['HostPort'])==data['ports'][service]
                   for bindings in row['NetworkSettings']['Ports'].values() if bindings for binding in bindings)
    return data
