from datetime import datetime,timedelta,timezone

import pytest

from platforms.workflow_hub.domain.paper_admission import qualification_for_paper,PaperAdmissionDenied


@pytest.mark.parametrize('change',['failed','scope','alpha','live','expired','future','revoked'])
def test_paper_gate_checks_whole_technical_qualification_at_authority_time(change):
    now=datetime.now(timezone.utc)
    row={'passed':True,'scope':'SYNTHETIC_PAPER_ONLY','real_alpha_qualified':False,'live_qualified':False,
        'valid_from':now-timedelta(seconds=1),'valid_to':now+timedelta(days=7),'revoked':False}
    qualification_for_paper(row,now)
    if change=='failed':row['passed']=False
    elif change=='scope':row['scope']='RESEARCH_PUBLISHED'
    elif change=='alpha':row['real_alpha_qualified']=True
    elif change=='live':row['live_qualified']=True
    elif change=='expired':row['valid_to']=now
    elif change=='future':row['valid_from']=now+timedelta(microseconds=1)
    else:row['revoked']=True
    with pytest.raises(PaperAdmissionDenied):qualification_for_paper(row,now)


def test_paper_feature_requires_explicit_unified_paper_configuration(monkeypatch):
    from apps.workflow_service.bootstrap import paper_enabled
    monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','0');assert not paper_enabled()
    monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','maybe')
    with pytest.raises(ValueError,match='boolean'):paper_enabled()
    monkeypatch.setenv('WORKFLOW_PAPER_ENABLED','1');monkeypatch.setenv('WORKFLOW_A_ENABLED','0')
    with pytest.raises(ValueError,match='requires'):paper_enabled()
