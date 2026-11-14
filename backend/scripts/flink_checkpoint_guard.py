"""Restore only a registered Flink job from its confirmed durable checkpoint."""
import hashlib
import re
from pathlib import Path

import httpx

from scripts.host_guardian import read,write


def reconcile(config,profile,state,*,client=None):
    if client is None:
        with httpx.Client(base_url=profile['FLINK_REST_URL'],trust_env=False,timeout=10) as owned:
            return reconcile(config,profile,state,client=owned)
    receipt=state/'flink-checkpoint.json'
    saved=read(receipt) if receipt.is_file() else None
    jar=Path(config['jar']);digest=hashlib.sha256(jar.read_bytes()).hexdigest()
    if digest!=config['jar_sha256']:raise ValueError('Registered JAR changed')
    response=client.get('/jobs/overview');response.raise_for_status()
    jobs=[row for row in response.json()['jobs'] if row['state'] not in {'CANCELED','FINISHED','FAILED'}]
    if len(jobs)>1:raise ValueError('Unexpected Flink jobs; do not duplicate or cancel')
    if jobs:
        job=jobs[0]
        approved=(saved or config)['job_id']
        if job['jid']!=approved or job['name']!=config['job_name']:raise ValueError('Unregistered Flink job')
        if job['state']!='RUNNING':return 'RECOVERING'
        response=client.get('/jobs/'+job['jid']+'/checkpoints');response.raise_for_status()
        checkpoint=response.json().get('latest',{}).get('completed')
        if checkpoint and checkpoint.get('status')=='COMPLETED':
            path=checkpoint.get('external_path','')
            if not path.startswith(config['checkpoint_prefix']) or '..' in path.split('/'):raise ValueError('Unregistered checkpoint path')
            write(receipt,{'job_id':job['jid'],'jar_sha256':digest,'external_path':path,'checkpoint_id':checkpoint['id']})
        return 'RUNNING'
    if not saved or saved['jar_sha256']!=digest or not saved['external_path'].startswith(config['checkpoint_prefix']):
        raise ValueError('No confirmed checkpoint; never silently rewind the source')
    with jar.open('rb') as stream:
        response=client.post('/jars/upload',files={'jarfile':(jar.name,stream,'application/java-archive')},timeout=60)
    response.raise_for_status();identifier=response.json()['filename'].replace('\\','/').rsplit('/',1)[-1]
    if not re.fullmatch('[A-Za-z0-9_.-]+',identifier):raise ValueError('Invalid uploaded JAR ID')
    arguments=list(config['program_args'])
    if '--clickhouse-password' in arguments:raise ValueError('Secrets belong in the private profile')
    arguments+=['--clickhouse-password',profile['CLICKHOUSE_PASSWORD']]
    response=client.post('/jars/'+identifier+'/run',json={'programArgsList':arguments,'parallelism':1,
        'savepointPath':saved['external_path'],'allowNonRestoredState':False})
    response.raise_for_status();job_id=response.json()['jobid']
    if not re.fullmatch('[0-9a-f]{32}',job_id):raise ValueError('Invalid restored job ID')
    write(receipt,{**saved,'job_id':job_id,'restored_from_job_id':saved['job_id']})
    return 'RESTORED'
