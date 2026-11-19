"""Trusted numeric role calculation in a credential-free bounded child process."""
import argparse
from pathlib import Path
from zoneinfo import ZoneInfo

from platforms.factor_hub.adapters.phase_capabilities import read_packet,write_packet,compute_capabilities
from platforms.workflow_hub.domain.role_factors import evaluate_proposals


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--input',type=Path,required=True)
    parser.add_argument('--sha256',required=True)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    ZoneInfo('Asia/Shanghai')
    packet=read_packet(args.input,role='workflow-role-evaluation',expected_hash=args.sha256,max_bytes=8*1024**2)
    payload=packet['payload']
    with compute_capabilities(read_paths=(args.input,),write_paths=(args.output,)):
        result=evaluate_proposals(payload['proposals'],payload['rows'],payload['plan'])
        write_packet(args.output,role='workflow-role-evaluation',run_id=packet['run_id'],request_hash=packet['request_hash'],payload=result)


if __name__=='__main__':main()
