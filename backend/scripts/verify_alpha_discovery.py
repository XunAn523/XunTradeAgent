"""Fresh owned-process recomputation without database, credentials or training."""
import argparse
import asyncio
import hashlib
import json
from pathlib import Path
from platforms.factor_hub.adapters.mining_process import run_process
from platforms.factor_hub.adapters.phase_capabilities import compute_environment


async def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory',type=Path,required=True);parser.add_argument('--python',type=Path,required=True)
    args=parser.parse_args();directory=args.directory.resolve();receipt=json.loads((directory/'receipt.json').read_text(encoding='utf-8'))
    if receipt['outcome']['state']!='SUCCEEDED' or not receipt['result_sha256']: raise ValueError('Successful discovery receipt required')
    if hashlib.sha256((directory/'input.json').read_bytes()).hexdigest()!=receipt['input_sha256']: raise ValueError('Discovery input changed')
    verification=directory/'verification';verification.mkdir(exist_ok=False)
    environment=compute_environment();environment['PYTHONPATH']=str(Path(__file__).resolve().parents[1])
    outcome=await run_process([str(args.python.resolve()),str(directory/'adapter.py'),
        '--input',str(directory/'input.json'),'--sha256',receipt['input_sha256'],
        '--verify-result-sha256',receipt['result_sha256'],'--verification-output',str(verification/'verified.json')],
        cwd=Path(__file__).resolve().parents[1],environment=environment,directory=verification,seconds=60,memory_mb=2048)
    if outcome.state!='SUCCEEDED': raise RuntimeError('Independent discovery verification '+outcome.state)
    print((verification/'verified.json').read_text(encoding='utf-8'))


if __name__=='__main__':asyncio.run(main())
