"""Private CLI for trusted, credential-free compute subprocesses."""
import argparse
import json
import os
from pathlib import Path
import sys
import time
from zoneinfo import ZoneInfo

# Load registered implementation and timezone data before restricting ordinary IO.
from platforms.factor_hub.application.mining_phases import search_phase,validation_phase
from platforms.factor_hub.adapters.phase_capabilities import compute_capabilities,read_packet,write_packet
from platforms.factor_hub.domain.mining_contracts import canonical_hash


def measured_usage():
    import psutil
    memory=psutil.Process().memory_info()
    if sys.platform=="win32":
        peak=memory.peak_wset
    else:
        import resource
        peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=="darwin" else 1024)
    return {"maximum_rss_bytes":peak,"elapsed_ms":0}


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--role",choices=("search","validate"),required=True)
    parser.add_argument("--input",type=Path,required=True)
    parser.add_argument("--input-sha256",required=True)
    parser.add_argument("--directory",type=Path,required=True)
    parser.add_argument('--admission-seconds',type=float)
    arguments=parser.parse_args()
    if arguments.role=='search' and (arguments.admission_seconds is None or not 0<arguments.admission_seconds<=3600):
        parser.error('search requires a bounded admission wait')
    ZoneInfo("Asia/Shanghai")
    directory=arguments.directory.resolve()
    directory.mkdir(parents=True,exist_ok=True)
    journal=directory/"progress.ndjson"
    output=directory/"result.json"
    admitted=directory/'admissions.ndjson'
    start=time.monotonic()
    def progress(item):
        with journal.open("a",encoding="utf-8") as stream:
            stream.write(json.dumps(item,allow_nan=False,separators=(",",":"))+"\n")
            stream.flush()
            os.fsync(stream.fileno())
        if item['type']=='START':
            permit=canonical_hash({'run_id':packet['run_id'],'request_hash':packet['request_hash'],'progress':item})
            while True:
                if admitted.stat().st_size>4*1024**2:
                    raise ValueError('admission journal exceeds its byte budget')
                if permit+'\n' in admitted.read_text(encoding='utf-8'):
                    break
                if time.monotonic()-start>=arguments.admission_seconds:
                    raise TimeoutError('trial admission deadline exceeded')
                time.sleep(.01)
    reads=(arguments.input,admitted) if arguments.role=='search' else (arguments.input,)
    with compute_capabilities(read_paths=reads,write_paths=(output,journal)):
        packet=read_packet(arguments.input,role=arguments.role,expected_hash=arguments.input_sha256)
        result=search_phase(packet["payload"],progress=progress) if arguments.role=="search" else validation_phase(packet["payload"])
    # Collect OS high-water usage after restoring ordinary IO, including brief peaks.
    usage=measured_usage()
    usage["elapsed_ms"]=int((time.monotonic()-start)*1000)
    write_packet(output,role=arguments.role,run_id=packet["run_id"],request_hash=packet["request_hash"],
        payload={"result":result,"usage":usage})


if __name__=="__main__":
    main()
