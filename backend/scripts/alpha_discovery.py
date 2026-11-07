"""Run actual AlphaMaster RL on an authorized immutable search prefix only."""
import argparse
import asyncio
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import sys
from apps.market_gateway.config import MarketGatewaySettings
from apps.mvp_service.config import MvpResearchSettings
from apps.mvp_service.bootstrap import build_artifact_store
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
from platforms.data_hub.domain.data_use import DataUse
from platforms.factor_hub.adapters.mining_process import run_process
from platforms.factor_hub.adapters.phase_capabilities import compute_environment


def freeze_source(source,destination):
    source=source.resolve();manifest={}
    paths=[source/'LICENSE',*sorted((source/'model_core').glob('*.py')),
        source/'strategy_manager/__init__.py',source/'strategy_manager/signal.py']
    if not (source/'model_core/engine.py').is_file(): raise ValueError('AlphaMaster engine checkout required')
    for path in paths:
        if path.is_symlink() or not path.resolve().is_relative_to(source): raise ValueError('Reference source escapes checkout')
        raw=path.read_bytes();name=path.relative_to(source).as_posix();target=destination/name
        target.parent.mkdir(parents=True,exist_ok=True)
        with target.open('xb') as stream:stream.write(raw)
        manifest[name]=hashlib.sha256(raw).hexdigest()
    return manifest


async def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--snapshot-id',required=True);parser.add_argument('--prefix-bars',type=int,required=True)
    parser.add_argument('--reference-root',type=Path,required=True);parser.add_argument('--python',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True);parser.add_argument('--seed',type=int,default=7)
    parser.add_argument('--steps',type=int,default=4);parser.add_argument('--batch-size',type=int,default=8)
    parser.add_argument('--formula-length',type=int,default=6);parser.add_argument('--seconds',type=float,default=120)
    parser.add_argument('--memory-mb',type=int,default=2048);args=parser.parse_args()
    if (not 128<=args.prefix_bars<=2000 or not 1<=args.steps<=32 or not 4<=args.batch_size<=32
            or args.steps*args.batch_size>256 or not 4<=args.formula_length<=8
            or not 1<=args.seconds<=300 or not 512<=args.memory_mb<=4096 or not args.python.is_file()):
        raise ValueError('Discovery budget or interpreter is invalid')
    MarketGatewaySettings.from_environment();settings=MvpResearchSettings.from_environment()
    snapshots=DatasetSnapshotService(database_url=settings.database_url,artifact_store=build_artifact_store(settings),query_bars=None,history_reader=None)
    try:descriptor,bars=await snapshots.read_rows(args.snapshot_id,DataUse.FACTOR)
    finally:await snapshots.close()
    if len(descriptor['members'])!=1 or len(bars)<=args.prefix_bars or descriptor['members'][0]['timeframe']!='1d':
        raise ValueError('Select one daily prefix strictly shorter than the immutable snapshot')
    selected=bars[:args.prefix_bars]
    for row in selected:
        for key in ('open','high','low','close','volume'):
            if row.get(key) is None or not 0<float(row[key])<1e20: raise ValueError('Discovery needs finite positive OHLCV')
    directory=args.output.resolve();directory.mkdir(parents=True,exist_ok=False)
    manifest=freeze_source(args.reference_root,directory/'upstream')
    adapter=Path(__file__).resolve().parents[1]/'platforms/factor_hub/adapters/alpha_discovery_worker.py'
    adapter_raw=adapter.read_bytes();(directory/'adapter.py').write_bytes(adapter_raw)
    prefix_raw=json.dumps(selected,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
    packet={'schema_version':'alpha-discovery.v1','source_snapshot_id':args.snapshot_id,
        'source_snapshot_hash':descriptor['snapshot_hash'],'input_hash':hashlib.sha256(prefix_raw).hexdigest(),
        'source_manifest':manifest,'bars':selected,'seed':args.seed,'steps':args.steps,'batch_size':args.batch_size,'formula_length':args.formula_length}
    packet['adapter_sha256']=hashlib.sha256(adapter_raw).hexdigest()
    raw=json.dumps(packet,sort_keys=True,separators=(',',':'),allow_nan=False).encode();input_file=directory/'input.json';input_file.write_bytes(raw)
    environment=compute_environment();environment['PYTHONPATH']=str(Path(__file__).resolve().parents[1])
    outcome=await run_process([str(args.python.resolve()),str(directory/'adapter.py'),
        '--input',str(input_file),'--sha256',hashlib.sha256(raw).hexdigest()],cwd=Path(__file__).resolve().parents[1],
        environment=environment,directory=directory,seconds=args.seconds,memory_mb=args.memory_mb,output_limit=16*1024**2)
    receipt={'schema_version':'alpha-discovery-receipt.v1','outcome':asdict(outcome),'input_sha256':hashlib.sha256(raw).hexdigest(),
        'publication_eligible':False,'result_sha256':None}
    if outcome.state=='SUCCEEDED':
        result=json.loads((directory/'result.json').read_text(encoding='utf-8'))
        if result['input_hash']!=packet['input_hash'] or result['service_credentials_present']:
            raise ValueError('Discovery output identity or process isolation failed')
        receipt['result_sha256']=hashlib.sha256((directory/'result.json').read_bytes()).hexdigest()
        receipt.update(steps_completed=result['steps_completed'],trials=len(result['trials']),
            causal_candidates=len(result['candidates']),parameters_changed=result['initial_parameters_sha256']!=result['final_parameters_sha256'])
    (directory/'receipt.json').write_text(json.dumps(receipt,indent=2),encoding='utf-8')
    print(json.dumps(receipt))
    if outcome.state!='SUCCEEDED': raise SystemExit(1)


if __name__=='__main__':asyncio.run(main())
