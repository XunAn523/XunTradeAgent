import hashlib
import json
import pytest
from scripts.paper_trial_status import write_evidence

def test_observation_is_immutable_and_never_promotes_elapsed_dates_to_acceptance(tmp_path):
    directory=tmp_path/'observation'
    status={'observed_sessions':['2026-11-09','2026-11-10'],'cash_ledger_mismatches':0}
    write_evidence(directory,status)
    receipt=json.loads((directory/'receipt.json').read_bytes())
    assert receipt['state']=='COMMITTED' and receipt['multiday_accepted'] is False
    assert hashlib.sha256((directory/'status.json').read_bytes()).hexdigest()==receipt['status_sha256']
    with pytest.raises(FileExistsError):write_evidence(directory,{'changed':True})
    assert json.loads((directory/'status.json').read_bytes())==status
