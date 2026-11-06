"""Bounded read-only Flink job/checkpoint observations; no job mutations."""
import asyncio
from datetime import datetime,timezone
import http.client
import json
import re
import time
from urllib.parse import urlsplit


class FlinkJobUnavailable(RuntimeError):pass
class FlinkCheckpointUnavailable(RuntimeError):pass
class FlinkCheckpointStale(RuntimeError):pass
class FlinkResponseInvalid(RuntimeError):pass


MAX_RESPONSE_BYTES=1024*1024
JOB_NAME='xuntradeagent-market-bar-normalizer-v1'


def read_json(base_url,path):
    endpoint=urlsplit(base_url)
    if (endpoint.scheme not in {'http','https'} or not endpoint.hostname or endpoint.username or endpoint.password
            or endpoint.query or endpoint.fragment):
        raise ValueError('Flink REST requires an HTTP(S) URL without credentials or query')
    connection_type=http.client.HTTPSConnection if endpoint.scheme=='https' else http.client.HTTPConnection
    connection=connection_type(endpoint.hostname,endpoint.port,timeout=1)
    deadline=time.monotonic()+1
    try:
        connection.connect()
        transport=connection.sock
        transport.settimeout(max(.001,deadline-time.monotonic()))
        connection.request('GET',endpoint.path.rstrip('/')+path,headers={'Accept':'application/json'})
        response=connection.getresponse()
        if response.status!=200:raise FlinkResponseInvalid('Flink REST did not return a successful observation')
        length=response.getheader('Content-Length')
        if length is not None and (not length.isdecimal() or int(length)>MAX_RESPONSE_BYTES):
            raise FlinkResponseInvalid('Flink REST response exceeds the observation budget')
        chunks=[];size=0
        while True:
            if response.isclosed():break
            remaining=deadline-time.monotonic()
            if remaining<=0:raise TimeoutError('Flink REST observation deadline expired')
            transport.settimeout(min(1,remaining))
            chunk=response.read1(min(16384,MAX_RESPONSE_BYTES+1-size))
            if not chunk:break
            chunks.append(chunk);size+=len(chunk)
            if size>MAX_RESPONSE_BYTES:raise FlinkResponseInvalid('Flink REST response exceeds the observation budget')
        payload=b''.join(chunks)
        document=json.loads(payload)
        if not isinstance(document,dict):raise FlinkResponseInvalid('Flink REST observation must be an object')
        return document
    finally:connection.close()


async def observe_flink(base_url,*,now=None):
    overview=await asyncio.to_thread(read_json,base_url,'/jobs/overview')
    jobs=overview.get('jobs')
    if not isinstance(jobs,list) or len(jobs)>256:raise FlinkResponseInvalid('Invalid Flink job inventory')
    if any(not isinstance(row,dict) for row in jobs):raise FlinkResponseInvalid('Invalid Flink job inventory')
    active=[row for row in jobs if row.get('name')==JOB_NAME and row.get('state') not in {'FINISHED','CANCELED','FAILED','SUSPENDED'}]
    if len(active)!=1 or active[0].get('state')!='RUNNING':raise FlinkJobUnavailable('Exactly one running normalizer is required')
    job=active[0].get('jid')
    if not isinstance(job,str) or not re.fullmatch('[0-9a-f]{32}',job):raise FlinkResponseInvalid('Invalid Flink job identity')
    checkpoints=await asyncio.to_thread(read_json,base_url,'/jobs/'+job+'/checkpoints')
    counts=checkpoints.get('counts');latest=checkpoints.get('latest')
    completed=latest.get('completed') if isinstance(latest,dict) else None
    if (not isinstance(counts,dict) or type(counts.get('completed')) is not int or counts['completed']<1
            or not isinstance(completed,dict) or completed.get('status')!='COMPLETED'):
        raise FlinkCheckpointUnavailable('A completed checkpoint is required')
    timestamp=completed.get('latest_ack_timestamp')
    if type(timestamp) is not int or not 0<timestamp<253402300800000:
        raise FlinkResponseInvalid('Invalid checkpoint observation time')
    age=(time.time() if now is None else now)-timestamp/1000
    if not -5<=age<=120:raise FlinkCheckpointStale('The last completed checkpoint is stale or its clock is invalid')
    return {'job_id':job,'job_name':JOB_NAME,'state':'RUNNING','checkpoints_completed':counts['completed'],
        'last_checkpoint_at':datetime.fromtimestamp(timestamp/1000,timezone.utc).isoformat(),'checkpoint_age_seconds':round(max(0,age),3)}
