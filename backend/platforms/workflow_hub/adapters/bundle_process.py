import hashlib
from pathlib import Path
import sys

from platforms.factor_hub.adapters.mining_process import run_process
from platforms.factor_hub.adapters.phase_capabilities import compute_environment,read_packet,write_packet
from platforms.factor_hub.domain.mining_contracts import canonical_hash


async def compute_backtests(run_id,payload,directory,*,seconds=30,memory_mb=512):
    directory=Path(directory).resolve();directory.mkdir(parents=True,exist_ok=True)
    source,target=directory/'input.json',directory/'result.json'
    if source.exists():raise ValueError('Bundle computation requires a new attempt directory')
    request_hash=canonical_hash(payload)
    checksum=write_packet(source,role='workflow-bundle-backtests',run_id=run_id,request_hash=request_hash,payload=payload)
    outcome=await run_process([sys.executable,'-m','apps.workflow_service.bundle_compute','--input',str(source),'--sha256',checksum,'--output',str(target)],
        cwd=Path(__file__).resolve().parents[3],environment=compute_environment(),directory=directory,seconds=seconds,memory_mb=memory_mb,output_limit=32*1024**2)
    if outcome.state!='SUCCEEDED':raise ValueError('BUNDLE_COMPUTE_'+(outcome.reason or outcome.state))
    packet=read_packet(target,role='workflow-bundle-backtests',expected_hash=hashlib.sha256(target.read_bytes()).hexdigest(),max_bytes=32*1024**2)
    if packet['run_id']!=run_id or packet['request_hash']!=request_hash:raise ValueError('Bundle output identity differs')
    return packet['payload']
