import pytest

from scripts.workflow_baseline import WORKLOAD, benchmark, file_manifest


def test_baseline_detects_content_changes_without_returning_content(tmp_path):
    artifact = tmp_path/'report.json'
    artifact.write_text('{"cash":"100.00"}', encoding='utf-8')
    before = file_manifest(tmp_path)
    assert set(before['report.json']) == {'bytes', 'sha256'}
    artifact.write_text('{"cash":"101.00"}', encoding='utf-8')
    assert before != file_manifest(tmp_path)
    (tmp_path/'owner.lock').touch()
    assert 'owner.lock' not in file_manifest(tmp_path)


@pytest.mark.parametrize('filename', ['.env', '.env.local', 'credential.key', 'certificate.pem'])
def test_baseline_refuses_credential_files(tmp_path, filename):
    (tmp_path/filename).write_text('private', encoding='utf-8')
    with pytest.raises(ValueError, match='Credential'):
        file_manifest(tmp_path)


def test_fixed_calculation_baseline_reproduces_without_model_or_orders():
    first, second = benchmark(), benchmark()
    assert first['result_hash'] == second['result_hash']
    assert first['bars'] == 1000 and first['attempts'] == 18
    assert WORKLOAD['paid_model_calls_in_baseline'] == 0
    assert WORKLOAD['execution'] == 'DISABLED'
