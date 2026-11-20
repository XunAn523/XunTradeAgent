"""Inspect existing A/PA loop evidence without model or trading execution."""
import argparse,asyncio,json,os
from pathlib import Path
from uuid import UUID,uuid4
from platforms.workflow_hub.application.loop_acceptance import LoopAcceptance
from platforms.shared.runtime.database import resolve_database_url

async def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--a-run-id',type=UUID,required=True);parser.add_argument('--pa-run-id',type=UUID,required=True)
    parser.add_argument('--profile-file',type=Path);parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    if args.output.suffix!='.json':raise ValueError('JSON_OUTPUT_REQUIRED')
    service=None
    try:
        os.environ['XUNTRADE_LOAD_LOCAL_CONFIG']='0'
        if args.profile_file:
            if args.profile_file.is_symlink() or args.profile_file.stat().st_size>65536:raise ValueError('LOCAL_PROFILE_INVALID')
            profile=json.loads(args.profile_file.read_text(encoding='utf-8-sig'))
            if profile.get('EXECUTION_MODE')!='paper':raise ValueError('PAPER_PROFILE_REQUIRED')
            # Deliberately do not load LLM credentials or model configuration.
            for name in ('DATABASE_URL','CLICKHOUSE_URL','CLICKHOUSE_USER','CLICKHOUSE_PASSWORD','ARTIFACT_STORE','ARTIFACT_LOCAL_DIR','MVP_RESEARCH_BACKEND'):
                if name in profile:os.environ[name]=profile[name]
        service=LoopAcceptance(resolve_database_url())
        result=await service.inspect(str(args.a_run_id),str(args.pa_run_id))
    except Exception as error:
        result={'version':'workflow-loop-acceptance-v1','state':'FAIL','error_class':type(error).__name__,'gates':[],'new_model_calls':0,'live_qualified':False}
    finally:
        if service is not None:
            try:await service.close()
            except Exception as error:result={'version':'workflow-loop-acceptance-v1','state':'FAIL','error_class':type(error).__name__,'gates':[],'new_model_calls':0,'live_qualified':False}
    args.output.parent.mkdir(parents=True,exist_ok=True)
    temporary=args.output.with_name(args.output.name+'.'+uuid4().hex+'.tmp')
    temporary.write_text(json.dumps(result,ensure_ascii=False,indent=2,default=str),encoding='utf-8');os.replace(temporary,args.output)
    print(json.dumps({'state':result['state'],'gates':[{k:g[k] for k in ('name','state','reason')} for g in result['gates']],'new_model_calls':0}))
    return 0 if result['state']=='PASS' else 2 if result['state']=='WAIT' else 1

if __name__=='__main__':
    try:raise SystemExit(asyncio.run(main()))
    except Exception as error:
        print(json.dumps({'state':'FAIL','error_class':type(error).__name__}));raise SystemExit(1) from None
