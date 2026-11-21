"""Recorded runtime resources are never valid test targets, even with test-like names."""
import json,subprocess
from pathlib import Path
from urllib.parse import urlsplit

DEPLOYMENTS=Path(__file__).resolve().parents[1]/'var/deployments'

def manifests(root=DEPLOYMENTS):
    for path in Path(root).glob('*/runtime-manifest.json'):
        if path.is_symlink() or path.stat().st_size>262144:raise ValueError('INVALID_RUNTIME_REGISTRY')
        value=json.loads(path.read_text(encoding='utf-8'))
        if value.get('purpose')!='runtime' or not value.get('resources'):raise ValueError('INVALID_RUNTIME_REGISTRY')
        yield value

def mount_identity(mount):return (mount['Type'],str(mount.get('Name') or mount.get('Source')).replace('\\','/').casefold())

def deny_validation_resources(data,root=DEPLOYMENTS):
    resources=data.get('resources',{}).values() if data.get('resources') else data.get('services',{}).values()
    ids={str(r.get('id')) if isinstance(r,dict) else str(r) for r in resources}
    networks={data.get('network'),data.get('network_id')}
    volumes={mount_identity(m) for r in data.get('resources',{}).values() for m in r.get('mounts',[])}
    for runtime in manifests(root):
        if ids&{r['id'] for r in runtime['resources'].values()} or networks&{runtime['network']['id'],runtime['network']['name']}:
            raise ValueError('RUNTIME_RESOURCE_IS_NOT_A_TEST_TARGET')
        if volumes&{mount_identity(m) for r in runtime['resources'].values() for m in r.get('mounts',[])}:
            raise ValueError('RUNTIME_VOLUME_IS_NOT_A_TEST_TARGET')

def deny_validation_endpoint(url,root=DEPLOYMENTS):
    if not url:return
    value=url if '://' in url else 'tcp://'+url
    parsed=urlsplit(value);host='127.0.0.1' if parsed.hostname in {'localhost','127.0.0.1','::1'} else parsed.hostname
    for runtime in manifests(root):
        for resource in runtime['resources'].values():
            if parsed.hostname in {resource.get('name'),resource['id']} or any(host=='127.0.0.1' and parsed.port==p['port'] for p in resource.get('ports',[])):
                raise ValueError('RUNTIME_ENDPOINT_IS_NOT_A_TEST_TARGET')

def inspect(kind,identifier):
    args=['docker','network','inspect',identifier] if kind=='network' else ['docker','inspect',identifier]
    result=subprocess.run(args,capture_output=True,check=True,timeout=15)
    return json.loads(result.stdout)[0]

def verify_runtime(manifest,*,running=True,inspector=inspect):
    if manifest.get('purpose')!='runtime' or not manifest.get('resources'):raise ValueError('INVALID_RUNTIME_MANIFEST')
    network=manifest['network'];actual=inspector('network',network['id'])
    if actual['Id']!=network['id'] or actual['Name']!=network['name'] or any(actual.get('Labels',{}).get(k)!=v for k,v in network['labels'].items()):raise ValueError('RUNTIME_NETWORK_OWNERSHIP_CHANGED')
    for resource in manifest['resources'].values():
        row=inspector('container',resource['id'])
        if (row['Id']!=resource['id'] or row['Image']!=resource['image_id'] or any((row['Config'].get('Labels') or {}).get(k)!=v for k,v in resource['labels'].items())):raise ValueError('RUNTIME_CONTAINER_OWNERSHIP_CHANGED')
        if set(row['NetworkSettings']['Networks'])!={network['name']}:raise ValueError('RUNTIME_NETWORK_IS_NOT_ISOLATED')
        if {(*mount_identity(m),m['Destination']) for m in row['Mounts']}!={(*mount_identity(m),m['Destination']) for m in resource['mounts']}:raise ValueError('RUNTIME_VOLUME_CHANGED')
        ports={(v['HostIp'],int(v['HostPort']),int(key.split('/')[0])) for key,values in row['HostConfig']['PortBindings'].items() for v in values or []}
        if ports!={(p['host'],p['port'],p['container_port']) for p in resource['ports']}:raise ValueError('RUNTIME_PORT_CHANGED')
        if row['HostConfig']['RestartPolicy']['Name']!='unless-stopped':raise ValueError('RUNTIME_RESTART_POLICY_CHANGED')
        if running and not row['State']['Running']:raise ValueError('RUNTIME_CONTAINER_STOPPED')
    return manifest
