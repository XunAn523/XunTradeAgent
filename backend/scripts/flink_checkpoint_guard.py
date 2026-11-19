"""Restore only a registered Flink job from its confirmed durable checkpoint."""
import hashlib
import re
import time
from pathlib import Path
from uuid import uuid4

import httpx

from scripts.host_guardian import read,write
from platforms.shared.adapters.object_store.publication_lock import publication_lock


def restore_receipt(state,saved,config):
    identity='|'.join((saved['job_id'],saved['external_path'],saved['jar_sha256'],config.get('restore_authorization','')))
    folder=state/'flink-restore-attempts';folder.mkdir(exist_ok=True)
    return folder/(hashlib.sha256(identity.encode()).hexdigest()+'.json')


def pinned_savepoint(config,job,digest,state,client,receipt):
    """Periodic canonical savepoints survive checkpoint garbage collection."""
    prefix=config['savepoint_directory'].rstrip('/')+'/'
    if '..' in prefix.split('/') or not prefix.startswith(('file:/','s3://','hdfs://')):raise ValueError('Invalid registered savepoint directory')
    previous=read(receipt) if receipt.exists() else None
    interval=int(config.get('savepoint_interval_seconds',300))
    if not 30<=interval<=86400:raise ValueError('Invalid savepoint interval')
    if (previous and not previous.get('restored_from_job_id') and previous.get('kind')=='SAVEPOINT' and previous['job_id']==job['jid']
            and time.time()-previous['completed_epoch']<interval):return
    pending=state/('flink-savepoint-'+job['jid']+'.json')
    request=read(pending) if pending.exists() else None
    if request is None or request['state']=='COMPLETED':
        trigger=uuid4().hex
        request={'job_id':job['jid'],'trigger_id':trigger,'state':'SUBMITTING','target_directory':prefix}
        write(pending,request)  # Known trigger survives a lost HTTP acknowledgement.
        response=client.post('/jobs/'+job['jid']+'/savepoints',json={
            'triggerId':trigger,'target-directory':prefix,'cancel-job':False,'formatType':'CANONICAL'})
        response.raise_for_status()
        if response.json()['request-id']!=trigger:raise ValueError('Savepoint trigger acknowledgement differs')
        request['state']='PENDING';write(pending,request)
        return
    if request['target_directory']!=prefix:raise ValueError('Pending savepoint configuration differs')
    response=client.get('/jobs/'+job['jid']+'/savepoints/'+request['trigger_id']);response.raise_for_status()
    value=response.json()
    if value['status']['id']=='IN_PROGRESS':return
    operation=value.get('operation',{});location=operation.get('location','')
    if value['status']['id']!='COMPLETED' or operation.get('failure-cause') or not location.startswith(prefix) or '..' in location.split('/'):
        raise ValueError('Savepoint failed or has an unregistered path; review required')
    proof={'job_id':job['jid'],'jar_sha256':digest,'external_path':location,'kind':'SAVEPOINT',
        'savepoint_id':request['trigger_id'],'completed_epoch':time.time()}
    history=state/'flink-savepoints';history.mkdir(exist_ok=True)
    write(history/(request['trigger_id']+'.json'),proof)
    write(receipt,proof);request['state']='COMPLETED';write(pending,request)


def reconcile(config,profile,state,*,client=None):
    state=Path(state);state.mkdir(parents=True,exist_ok=True)
    with publication_lock(state/'flink-recovery',timeout=.2):
        return _reconcile(config,profile,state,client=client)


def _reconcile(config,profile,state,*,client=None):
    if client is None:
        with httpx.Client(base_url=profile['FLINK_REST_URL'],trust_env=False,timeout=10) as owned:
            return _reconcile(config,profile,state,client=owned)
    receipt=state/'flink-checkpoint.json'
    saved=read(receipt) if receipt.is_file() else None
    jar=Path(config['jar']);digest=hashlib.sha256(jar.read_bytes()).hexdigest()
    if digest!=config['jar_sha256']:raise ValueError('Registered JAR changed')
    response=client.get('/jobs/overview');response.raise_for_status()
    jobs=[row for row in response.json()['jobs'] if row['state'] not in {'CANCELED','FINISHED','FAILED'}]
    if len(jobs)>1:raise ValueError('Unexpected Flink jobs; do not duplicate or cancel')
    if jobs:
        job=jobs[0]
        attempt_path=restore_receipt(state,saved,config) if saved else None
        attempt=read(attempt_path) if attempt_path and attempt_path.exists() else None
        approved=attempt['job_id'] if attempt else (saved or config)['job_id']
        if job['jid']!=approved or job['name']!=config['job_name']:raise ValueError('Unregistered Flink job')
        if job['state']!='RUNNING':return 'RECOVERING'
        if config.get('savepoint_directory'):
            response=client.get('/jobs/'+job['jid']+'/checkpoints');response.raise_for_status()
            if not response.json().get('latest',{}).get('completed'):return 'RECOVERING'
            pinned_savepoint(config,job,digest,state,client,receipt)
            return 'RUNNING'
        response=client.get('/jobs/'+job['jid']+'/checkpoints');response.raise_for_status()
        checkpoint=response.json().get('latest',{}).get('completed')
        if checkpoint and checkpoint.get('status')=='COMPLETED':
            path=checkpoint.get('external_path','')
            if not path.startswith(config['checkpoint_prefix']) or '..' in path.split('/'):raise ValueError('Unregistered checkpoint path')
            write(receipt,{'job_id':job['jid'],'jar_sha256':digest,'external_path':path,'checkpoint_id':checkpoint['id']})
        return 'RUNNING'
    prefix=(config['savepoint_directory'].rstrip('/')+'/' if config.get('savepoint_directory') else config['checkpoint_prefix'])
    if (not saved or saved['jar_sha256']!=digest or not saved['external_path'].startswith(prefix)
            or '..' in saved['external_path'].split('/') or (config.get('savepoint_directory') and saved.get('kind')!='SAVEPOINT')):
        raise ValueError('No confirmed checkpoint; never silently rewind the source')
    if saved.get('restored_from_job_id'):raise ValueError('Previous restore has no new confirmed recovery point; review required')
    attempt_path=restore_receipt(state,saved,config)
    if attempt_path.exists():raise ValueError('Restore was already submitted; review required before another attempt')
    with jar.open('rb') as stream:
        response=client.post('/jars/upload',files={'jarfile':(jar.name,stream,'application/java-archive')},timeout=60)
    response.raise_for_status();identifier=response.json()['filename'].replace('\\','/').rsplit('/',1)[-1]
    if not re.fullmatch('[A-Za-z0-9_.-]+',identifier):raise ValueError('Invalid uploaded JAR ID')
    arguments=list(config['program_args'])
    if '--clickhouse-password' in arguments:raise ValueError('Secrets belong in the private profile')
    arguments+=['--clickhouse-password',profile['CLICKHOUSE_PASSWORD']]
    expected=uuid4().hex
    write(attempt_path,{'job_id':expected,'source_job_id':saved['job_id'],'external_path':saved['external_path'],'state':'SUBMITTING'})
    response=client.post('/jars/'+identifier+'/run',json={'jobId':expected,'programArgsList':arguments,'parallelism':1,
        'savepointPath':saved['external_path'],'allowNonRestoredState':False})
    response.raise_for_status();job_id=response.json()['jobid']
    if job_id!=expected:raise ValueError('Invalid restored job ID')
    write(attempt_path,{'job_id':job_id,'source_job_id':saved['job_id'],'external_path':saved['external_path'],'state':'ACKNOWLEDGED'})
    write(receipt,{**saved,'job_id':job_id,'restored_from_job_id':saved['job_id']})
    return 'RESTORED'
