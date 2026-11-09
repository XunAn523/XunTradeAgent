"""Validate bounded child outputs and enforce OS high-water measurements."""
from dataclasses import replace
import hashlib
import os
from pathlib import Path
import sys

from platforms.factor_hub.adapters.mining_process import run_process
from platforms.factor_hub.adapters.phase_capabilities import compute_environment,read_packet,write_packet
from platforms.factor_hub.domain.mining_contracts import canonical_hash


async def execute_phase(*,role,run_id,request_hash,payload,directory:Path,seconds,memory_mb,
                        grace_seconds=0.25,heartbeat=None,progress=None,preparation_environment=None):
    if role not in {"prepare","search","validate"}:
        raise ValueError("unknown registered compute phase")
    if preparation_environment is not None and role!="prepare":
        raise PermissionError("service credentials cannot be passed to compute phases")
    directory.mkdir(parents=True,exist_ok=True)
    input_file=directory/"input.json"
    if input_file.exists():
        raise ValueError("phase executor requires a new attempt directory")
    digest=write_packet(input_file,role=role,run_id=run_id,request_hash=request_hash,payload=payload)
    admitted=directory/'admissions.ndjson'
    callback=progress
    admission_args=[]
    if role=='search':
        if progress is None:
            raise ValueError('search requires a durable trial admission callback')
        if admitted.exists():
            raise ValueError('search requires a new admission journal')
        admitted.write_bytes(b'')
        admission_args=['--admission-seconds',str(seconds)]
        async def callback(item):
            # The repository callback returns only after its owned transaction
            # commits. Never grant permission on failure or cancellation.
            await progress(item)
            if item['type']=='START':
                permit=canonical_hash({'run_id':run_id,'request_hash':request_hash,'progress':item})
                with admitted.open('a',encoding='utf-8') as stream:
                    stream.write(permit+'\n')
                    stream.flush()
                    os.fsync(stream.fileno())
    python=sys.executable;environment=preparation_environment or compute_environment()
    entry=["apps.factor_mining_service.prepare"] if role=="prepare" else ["apps.factor_mining_service.compute","--role",role]
    if role=='search' and payload['configuration'].get('engine_id')=='alpha_master_rl_qualified_v1':
        from platforms.factor_hub.adapters.qualified_alpha_runtime import configured_runtime
        python,bundle=configured_runtime();python=str(python)
        environment={**environment,'XUNTRADE_ALPHA_BUNDLE':str(bundle)}
        entry=['apps.factor_mining_service.alpha_compute','--role','search']
    outcome=await run_process([python,"-m",*entry,*admission_args,
        "--input",str(input_file.resolve()),"--input-sha256",digest,"--directory",str(directory.resolve())],
        cwd=Path(__file__).resolve().parents[3],environment=environment,directory=directory,
        seconds=seconds,memory_mb=memory_mb,grace_seconds=grace_seconds,heartbeat=heartbeat,progress=callback)
    if outcome.state!="SUCCEEDED":
        return outcome,None
    result_file=directory/"result.json"
    if not result_file.exists() or result_file.stat().st_size>128*1024**2:
        return replace(outcome,state="FAILED",reason="COMPUTE_OUTPUT_UNAVAILABLE"),None
    packet=read_packet(result_file,role=role,expected_hash=hashlib.sha256(result_file.read_bytes()).hexdigest())
    if packet.get("run_id")!=run_id or packet.get("request_hash")!=request_hash:
        raise ValueError("compute output belongs to another run or request")
    usage=packet["payload"]["usage"]
    if any(type(usage.get(key)) is not int or not 0<=usage[key]<2**63 for key in ("maximum_rss_bytes","elapsed_ms")):
        raise ValueError("invalid child high-water measurements")
    outcome=replace(outcome,maximum_rss_bytes=max(outcome.maximum_rss_bytes,usage["maximum_rss_bytes"]))
    if outcome.maximum_rss_bytes>memory_mb*1024**2:
        return replace(outcome,state="BUDGET_EXHAUSTED",reason="MEMORY_LIMIT"),None
    return outcome,packet["payload"]["result"]
