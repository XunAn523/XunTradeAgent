"""Materialize and evaluate a bounded synthetic PIT contract into immutable files."""
import argparse
import hashlib
import json
import os
from pathlib import Path
from platforms.factor_hub.domain.panel_research import PanelInput, materialize, cross_sectional_report
from platforms.factor_hub.application.synthetic_panel import synthetic_panel


def run(request, directory):
    panel=materialize(request);report=cross_sectional_report(panel,request)
    outputs={'input.json':request.model_dump(mode='json'),'panel.json':panel,'evaluation.json':report}
    bodies={name:json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
        for name,value in outputs.items()}
    if sum(map(len,bodies.values()))>16*1024**2: raise ValueError('Panel artifact budget exceeded')
    directory.mkdir(parents=True,exist_ok=False)
    manifest={'schema_version':'panel-research-receipt.v1','state':'COMMITTED','input_hash':panel['input_hash'],
        'dataset_kind':request.dataset_kind,'publication_eligible':False,
        'files':{name:{'sha256':hashlib.sha256(body).hexdigest(),'bytes':len(body)} for name,body in bodies.items()}}
    # Receipt is published last. Interrupted directories without it are incomplete.
    for name,body in bodies.items():
        with (directory/name).open('xb') as stream: stream.write(body);stream.flush();os.fsync(stream.fileno())
    with (directory/'receipt.json').open('x',encoding='utf-8') as stream:
        json.dump(manifest,stream,ensure_ascii=False,indent=2);stream.flush();os.fsync(stream.fileno())
    return {'input_hash':panel['input_hash'],'sessions':len(panel['sessions']),
        'rows':sum(len(row['rows']) for row in panel['sessions']),'computable_dates':report['computable_dates'],
        'dataset_kind':request.dataset_kind,'publication_eligible':False}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    source=parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--synthetic',action='store_true');source.add_argument('--input',type=Path)
    parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    if args.input:
        if args.input.stat().st_size>4*1024**2: raise ValueError('Panel input budget exceeded')
        request=PanelInput.model_validate_json(args.input.read_bytes())
    else: request=synthetic_panel()
    print(json.dumps(run(request,args.output),ensure_ascii=False))


if __name__=='__main__':main()
