"""Freeze registered upstream; credentials and config.py are excluded."""
import argparse
import json
from pathlib import Path
from scripts.alpha_discovery import freeze_source
from platforms.factor_hub.domain.alpha_qualified import source_manifest

def main():
    p=argparse.ArgumentParser();p.add_argument('--reference-root',type=Path,required=True);p.add_argument('--output',type=Path,required=True);a=p.parse_args()
    a.output.mkdir(parents=True,exist_ok=False)
    actual=freeze_source(a.reference_root,a.output/'upstream')
    if actual!=source_manifest():raise ValueError('Upstream differs; qualify a new version')
    (a.output/'receipt.json').write_text(json.dumps({'state':'FROZEN','source_manifest':actual},indent=2),encoding='utf-8')
    print('Qualified source frozen; configure its upstream path and optional interpreter')

if __name__=='__main__':main()
