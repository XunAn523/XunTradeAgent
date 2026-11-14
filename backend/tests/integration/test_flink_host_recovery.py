import asyncio
import hashlib
import json
import subprocess
from uuid import uuid4

import httpx
import pytest

from tests.integration.test_flink_pipeline import flink,pipeline_required,pipeline_topics,wait_until,completed_checkpoint
from tests.integration.test_kafka_consumption import broker
from tests.flink_pipeline_support import BACKEND
from tests.local_pipeline_guard import inspect,container_endpoint
from scripts.flink_checkpoint_guard import reconcile


@pytest.mark.integration
async def test_guardian_restores_confirmed_checkpoint_after_actual_owned_jobmanager_restart(flink,pipeline_topics,tmp_path):
    assert flink.local is not None
    group='guardian-recovery-'+uuid4().hex
    jar=BACKEND/'jobs/flink/normalize-bars/target/normalize-bars.jar'
    job=await asyncio.to_thread(flink.run,jar,group=group)
    await wait_until(lambda:completed_checkpoint(flink,job))
    config={'jar':str(jar),'jar_sha256':hashlib.sha256(jar.read_bytes()).hexdigest(),'job_id':job,
        'job_name':'xuntradeagent-market-bar-normalizer-v1','checkpoint_prefix':'file:/validation-checkpoints/checkpoints/',
        'program_args':['--bootstrap-servers',container_endpoint(flink.local,'kafka'),
            '--clickhouse-http-url','http://'+container_endpoint(flink.local,'clickhouse'),
            '--clickhouse-user','default','--group-id',group,'--checkpoint-interval-ms','1000','--retain-checkpoints','true']}
    profile={'FLINK_REST_URL':str(flink.http.base_url),'CLICKHOUSE_PASSWORD':'test-only'}
    assert await asyncio.to_thread(reconcile,config,profile,tmp_path)=='RUNNING'
    saved=json.loads((tmp_path/'flink-checkpoint.json').read_text())
    manager=flink.containers[0];row=inspect('container',manager)
    assert row['Config']['Labels']['xuntrade.validation-token']==flink.token
    assert row['Config']['Labels']['xuntrade.local-run']==flink.local['token']
    await asyncio.to_thread(subprocess.run,['docker','restart',manager],capture_output=True,check=True,timeout=30)
    async def available():
        try:
            response=await asyncio.to_thread(flink.http.get,'/overview');response.raise_for_status()
            return response.json()['slots-total']>=2
        except httpx.HTTPError:return False
    await wait_until(available)
    assert await asyncio.to_thread(reconcile,config,profile,tmp_path)=='RESTORED'
    restored=json.loads((tmp_path/'flink-checkpoint.json').read_text());flink.jobs.append(restored['job_id'])
    assert restored['job_id']!=job
    await asyncio.to_thread(flink.wait_running,restored['job_id'])
    checkpoint=await wait_until(lambda:completed_checkpoint(flink,restored['job_id']))
    assert checkpoint['latest']['restored']['external_path']==saved['external_path']
    assert await asyncio.to_thread(reconcile,config,profile,tmp_path)=='RUNNING'
    (flink.directory/'guardian-recovery.json').write_text(json.dumps({'original_job':job,'restored_job':restored['job_id'],
        'restore_path':saved['external_path'],'restored':checkpoint['latest']['restored'],'actual_jobmanager_restart':True,'actual_host_reboot':False}))
