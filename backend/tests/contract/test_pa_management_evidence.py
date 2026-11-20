"""Local operator evidence must be complete, unchanged and entirely passed."""
import hashlib,json
import pytest
from scripts.pa_management import REQUIRED_CASES,qualification_manifest

def manifest(tmp_path,*,failure='',omit=False):
    names=sorted(REQUIRED_CASES)
    if omit:names.pop()
    raw=('<testsuites><testsuite>'+''.join('<testcase name="'+name+'">'+(failure if i==0 else '')+'</testcase>' for i,name in enumerate(names))+'</testsuite></testsuites>').encode()
    (tmp_path/'acceptance.xml').write_bytes(raw)
    path=tmp_path/'manifest.json'
    path.write_text(json.dumps({'artifacts':[{'path':'acceptance.xml','sha256':hashlib.sha256(raw).hexdigest()}]}))
    return path

def test_pa_operator_evidence_hash_and_required_coverage(tmp_path):
    path=manifest(tmp_path)
    result=qualification_manifest(path)
    assert result['artifacts'][0]['tests']==len(REQUIRED_CASES)
    assert result['artifacts'][0]['name']=='acceptance.xml'
    with (tmp_path/'acceptance.xml').open('ab') as file:file.write(b' ')
    with pytest.raises(ValueError,match='ARTIFACT_CHANGED'):qualification_manifest(path)

@pytest.mark.parametrize('failure',['<failure/>','<error/>','<skipped/>'])
def test_pa_operator_evidence_rejects_unpassed_cases(tmp_path,failure):
    with pytest.raises(ValueError,match='TESTS_NOT_PASSED'):qualification_manifest(manifest(tmp_path,failure=failure))

def test_pa_operator_evidence_rejects_missing_required_case(tmp_path):
    with pytest.raises(ValueError,match='REQUIRED_CASES_MISSING'):qualification_manifest(manifest(tmp_path,omit=True))
