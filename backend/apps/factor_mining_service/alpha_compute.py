"""Bounded qualified optional runtime; only the supplied search prefix is read."""
import argparse
import json
import os
from pathlib import Path
import socket
import time
from platforms.factor_hub.adapters.phase_capabilities import read_packet,write_packet
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.factor_hub.application.mining_phases import search_phase
from platforms.factor_hub.adapters.qualified_alpha_search import prepare_bundle,search
from apps.factor_mining_service.compute import measured_usage

def main():
    p=argparse.ArgumentParser();p.add_argument('--role',choices=['search'],required=True);p.add_argument('--input',type=Path,required=True)
    p.add_argument('--input-sha256',required=True);p.add_argument('--directory',type=Path,required=True);p.add_argument('--admission-seconds',type=float,required=True)
    a=p.parse_args();packet=read_packet(a.input,role='search',expected_hash=a.input_sha256)
    if any(os.getenv(name) for name in ('DATABASE_URL','AGENT_LLM_API_KEY','S3_SECRET_KEY')):raise PermissionError('Qualified compute received service credentials')
    prepare_bundle();directory=a.directory.resolve();training=directory/'training';training.mkdir(exist_ok=False);os.chdir(training)
    def denied(*args,**kwargs):raise PermissionError('Qualified compute has no network capability')
    socket.socket=denied
    start=time.monotonic();journal=directory/'progress.ndjson';admitted=directory/'admissions.ndjson'
    def progress(item):
        with journal.open('a',encoding='utf-8') as stream:
            stream.write(json.dumps(item,allow_nan=False,separators=(',',':'))+'\n');stream.flush();os.fsync(stream.fileno())
        if item['type']=='START':
            permit=canonical_hash({'run_id':packet['run_id'],'request_hash':packet['request_hash'],'progress':item})
            while permit+'\n' not in admitted.read_text(encoding='utf-8'):
                if admitted.stat().st_size>4*1024**2 or time.monotonic()-start>=a.admission_seconds:raise TimeoutError('Qualified admission expired')
                time.sleep(.01)
    result=search_phase(packet['payload'],progress=progress,searcher=search)
    usage=measured_usage();usage['elapsed_ms']=int((time.monotonic()-start)*1000)
    write_packet(directory/'result.json',role='search',run_id=packet['run_id'],request_hash=packet['request_hash'],payload={'result':result,'usage':usage})

if __name__=='__main__':main()
