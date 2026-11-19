import argparse
from pathlib import Path
from zoneinfo import ZoneInfo

from platforms.factor_hub.adapters.phase_capabilities import read_packet,write_packet,compute_capabilities
from platforms.workflow_hub.domain.bundles import research_backtests
from platforms.workflow_hub.domain.refinements import ablate
from platforms.workflow_hub.domain.independent import independent_backtest
from platforms.workflow_hub.domain.runtime_feedback import runtime_contrast


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--input',type=Path,required=True)
    parser.add_argument('--sha256',required=True)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();ZoneInfo('Asia/Shanghai')
    packet=read_packet(args.input,role='workflow-bundle-backtests',expected_hash=args.sha256,max_bytes=8*1024**2)
    data=packet['payload']
    with compute_capabilities(read_paths=(args.input,),write_paths=(args.output,)):
        if data.get('operation','RESEARCH')=='ABLATION':
            result=ablate(data['bundle'],data['rows'],data['plan'],data['reference_report_hash'])
        elif data.get('operation')=='INDEPENDENT':result=independent_backtest(data['bundle'],data['rows'],data['plan'])
        elif data.get('operation')=='RUNTIME':result=runtime_contrast(data['bundle'],data['plan'],data['rows'],data['segment'],data['selection'])
        elif data.get('operation','RESEARCH')=='RESEARCH':result=research_backtests(data['bundles'],data['rows'],data['plan'])
        else:raise ValueError('Unknown registered bundle operation')
        write_packet(args.output,role='workflow-bundle-backtests',run_id=packet['run_id'],request_hash=packet['request_hash'],payload=result)


if __name__=='__main__':main()
