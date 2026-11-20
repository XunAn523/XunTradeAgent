"""Review PA requests locally using the original grant authority; never print secrets."""
import argparse,asyncio,hashlib,json,os,re
from pathlib import Path
import xml.etree.ElementTree as ET
from platforms.shared.runtime.database import resolve_database_url
from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository
from platforms.workflow_hub.application.pa_management import PAManagement

REQUIRED_CASES={'test_pa_fill_rejects_risk_before_posting_and_replays_same_receipt',
    'test_pa_live_view_partial_then_manual_cancel_is_unique_and_keeps_protection',
    'test_pa_protective_exit_cannot_be_manually_cancelled','test_human_auto_race_accepts_one_plan_approval_and_preserves_finances',
    'test_pa_policy_revoke_races_partial_fill_without_lock_inversion','test_pa_policy_expiry_dispatches_cancel_but_retains_partial_protection'}

def private_json(path):
    path=Path(path)
    if path.is_symlink():raise ValueError('PA_LOCAL_AUTHORITY_FILE_INVALID')
    path=path.resolve()
    if not path.is_file() or path.stat().st_size>65536:raise ValueError('PA_LOCAL_AUTHORITY_FILE_INVALID')
    return json.loads(path.read_text(encoding='utf-8-sig'))

def qualification_manifest(path):
    path=Path(path);proof=private_json(path);path=path.resolve();artifacts=[];cases=set()
    for item in proof.get('artifacts',[]):
        source=path.parent/item['path']
        if source.is_symlink():raise ValueError('PA_QUALIFICATION_ARTIFACT_INVALID')
        source=source.resolve()
        if not source.is_file() or source.stat().st_size>10*1024**2:raise ValueError('PA_QUALIFICATION_ARTIFACT_INVALID')
        raw=source.read_bytes();checksum=hashlib.sha256(raw).hexdigest()
        if checksum!=item['sha256']:raise ValueError('PA_QUALIFICATION_ARTIFACT_CHANGED')
        tree=ET.fromstring(raw);tests=list(tree.iter('testcase'))
        if not tests or any(list(t.iter('failure')) or list(t.iter('error')) or list(t.iter('skipped')) for t in tests):raise ValueError('PA_QUALIFICATION_TESTS_NOT_PASSED')
        cases.update(t.attrib.get('name','').split('[')[0] for t in tests)
        artifacts.append({'name':source.name,'sha256':checksum,'tests':len(tests),'failed':0,'skipped':0})
    if not REQUIRED_CASES<=cases:raise ValueError('PA_QUALIFICATION_REQUIRED_CASES_MISSING')
    return proof|{'artifacts':artifacts}

async def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=['review']);parser.add_argument('--request-id',required=True)
    parser.add_argument('--decision',choices=['approve','reject'],required=True)
    parser.add_argument('--authority-file',type=Path,required=True)
    parser.add_argument('--profile-file',type=Path,help='Explicit local deployment profile; only DB and safe model metadata are loaded')
    parser.add_argument('--qualification-manifest',type=Path)
    parser.add_argument('--reason',required=True)
    args=parser.parse_args();authority=private_json(args.authority_file)
    if args.profile_file:
        profile=private_json(args.profile_file)
        for name in ('DATABASE_URL','WORKFLOW_B_MODEL_METADATA'):os.environ[name]=profile[name]
        os.environ['XUNTRADE_LOAD_LOCAL_CONFIG']='0'
    if set(authority)!={'grant_id','authority_key'}:raise ValueError('PA_LOCAL_AUTHORITY_FILE_INVALID')
    repo=DispatchRepository(resolve_database_url())
    try:
        request=await (await repo.pool()).fetchrow('select grant_id,kind from pa.management_requests where request_id=$1::uuid',args.request_id)
        if request is None or str(request['grant_id'])!=authority['grant_id']:raise ValueError('PA_LOCAL_AUTHORITY_SCOPE')
        proof=qualification_manifest(args.qualification_manifest) if args.qualification_manifest else None
        current=None
        if request['kind']=='AUTO_POLICY' and args.decision=='approve':
            from apps.pa_service.bootstrap import model_metadata
            current=model_metadata()
        result=await PAManagement(repo).review(args.request_id,'APPROVED' if args.decision=='approve' else 'REJECTED',authority['authority_key'],args.reason,qualification=proof,current_model=current)
        print(json.dumps(result,ensure_ascii=True))
    finally:await repo.close()

if __name__=='__main__':
    try:asyncio.run(main())
    except Exception as error:
        code=str(error) if isinstance(error,ValueError) and re.fullmatch('PA_[A-Z0-9_]+',str(error)) else 'PA_MANAGEMENT_'+type(error).__name__.upper()
        print(json.dumps({'state':'REJECTED','code':code}));raise SystemExit(1) from None
