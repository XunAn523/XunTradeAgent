"""A failed inspection must invalidate a prior success receipt without leaking config."""
import json,os,subprocess,sys
from pathlib import Path

def test_loop_cli_replaces_stale_success_on_invalid_profile(tmp_path):
    profile=tmp_path/'profile.json';profile.write_text('{NEVER_ECHO_FIXTURE_SECRET')
    output=tmp_path/'receipt.json';output.write_text('{"state":"PASS"}')
    result=subprocess.run([sys.executable,'-m','scripts.workflow_loop_acceptance','--a-run-id','00000000-0000-0000-0000-000000000001',
        '--pa-run-id','00000000-0000-0000-0000-000000000002','--profile-file',str(profile),'--output',str(output)],
        cwd=Path(__file__).resolve().parents[2],env={**os.environ,'XUNTRADE_LOAD_LOCAL_CONFIG':'0'},capture_output=True,text=True,timeout=10)
    assert result.returncode==1
    assert json.loads(output.read_text())['state']=='FAIL'
    assert 'NEVER_ECHO_FIXTURE_SECRET' not in result.stdout+result.stderr+output.read_text()
