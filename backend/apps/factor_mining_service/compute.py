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
    arguments=parser.parse_args()
    ZoneInfo("Asia/Shanghai")
    directory=arguments.directory.resolve()
    directory.mkdir(parents=True,exist_ok=True)
    journal=directory/"progress.ndjson"
    output=directory/"result.json"
    start=time.monotonic()
    def progress(item):
        with journal.open("a",encoding="utf-8") as stream:
            stream.write(json.dumps(item,allow_nan=False,separators=(",",":"))+"\n")
            stream.flush()
            os.fsync(stream.fileno())
    with compute_capabilities(read_paths=(arguments.input,),write_paths=(output,journal)):
        packet=read_packet(arguments.input,role=arguments.role,expected_hash=arguments.input_sha256)
        result=search_phase(packet["payload"],progress=progress) if arguments.role=="search" else validation_phase(packet["payload"])
    # Collect OS high-water usage after restoring ordinary IO, including brief peaks.
    usage=measured_usage()
    usage["elapsed_ms"]=int((time.monotonic()-start)*1000)
    write_packet(output,role=arguments.role,run_id=packet["run_id"],request_hash=packet["request_hash"],
        payload={"result":result,"usage":usage})


if __name__=="__main__":
    main()
