"""Bounded resource faults in a fresh, labelled throwaway container only."""
import asyncio
import json
from pathlib import Path
import socket
import subprocess
import time
from uuid import uuid4

import pytest
from redis.asyncio import Redis


@pytest.mark.integration
async def test_owned_tmpfs_enospc_and_cache_eviction_vs_coordination_noeviction(tmp_path):
    token=uuid4().hex;label='xuntrade.capacity-test='+token
    image='redis:7-alpine'
    # Use only a locally installed image; no uncontrolled pull or host disk fill.
    subprocess.run(['docker','image','inspect',image],capture_output=True,check=True,timeout=10)
    result=subprocess.run(['docker','run','--detach','--label',label,'--memory','96m',
        '--tmpfs','/budget:rw,size=1m','--publish','127.0.0.1::6379',image,
        'redis-server','--maxmemory','8mb','--maxmemory-policy','allkeys-lfu','--save',''],
        capture_output=True,check=True,timeout=20)
    identity=result.stdout.decode().strip()
    receipt=tmp_path/'owned-capacity.json';receipt.write_text(json.dumps({'id':identity,'label':label}))
    client=None
    def inspect():
        row=json.loads(subprocess.check_output(['docker','inspect',identity],timeout=10))[0]
        assert row['Id']==identity and row['Config']['Labels']['xuntrade.capacity-test']==token
        return row
    try:
        row=inspect();port=int(row['NetworkSettings']['Ports']['6379/tcp'][0]['HostPort'])
        client=Redis(host='127.0.0.1',port=port)
        deadline=time.monotonic()+10
        while True:
            try:await client.ping();break
            except Exception:
                if time.monotonic()>deadline:raise
                await asyncio.sleep(.1)
        samples=[];value=b'x'*32768
        for index in range(400):
            start=time.monotonic();await client.set('owned:'+str(index),value);samples.append(time.monotonic()-start)
        assert (await client.info('stats'))['evicted_keys']>0
        assert await client.dbsize()<400
        await client.flushdb();await client.config_set('maxmemory-policy','noeviction')
        from redis.exceptions import OutOfMemoryError
        with pytest.raises(OutOfMemoryError):
            for index in range(400):await client.set('owned:'+str(index),value)
        assert await client.exists('owned:0')==1
        inspect()
        full=subprocess.run(['docker','exec',identity,'sh','-c','dd if=/dev/zero of=/budget/owned-block bs=1024 count=2048'],capture_output=True,timeout=10)
        assert full.returncode!=0 and b'No space left on device' in full.stderr
        assert await client.ping()
        (tmp_path/'capacity-result.json').write_text(json.dumps({'requests':len(samples),'value_bytes':len(value),
            'latency_p95_seconds':sorted(samples)[int(len(samples)*.95)-1],
            'cache_eviction_observed':True,'coordination_oom_preserved_first_key':True,
            'tmpfs_limit_bytes':1024**2,'enospc_observed':True,'scope':'loopback throwaway container; no business capacity claim'}))
    finally:
        if client:await client.aclose()
        inspect();subprocess.run(['docker','rm','--force',identity],capture_output=True,check=True,timeout=15)
