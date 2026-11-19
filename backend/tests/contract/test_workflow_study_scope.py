import pytest

from platforms.workflow_hub.domain.study import study_plan


def test_purged_fixed_segments_have_disjoint_labels_and_finite_budgets():
    plan=study_plan(300)
    train,selection,holdout=(plan['segments'][key] for key in ('train','selection','holdout'))
    assert train['stop']<selection['start']<selection['stop']<holdout['start']<holdout['stop']
    assert train['stop']+plan['label_horizon']<selection['start']
    assert selection['stop']+plan['label_horizon']<holdout['start']
    assert plan['research_prefix_stop']<holdout['start']
    assert [segment['stop']-segment['start'] for segment in (train,selection,holdout)]==[149,58,58]
    assert plan['limits']=={'candidates':16,'combinations':8,'backtests':24,'model_requests':8}


@pytest.mark.parametrize('size',[0,100,200])
def test_insufficient_role_samples_do_not_relax_the_study(size):
    with pytest.raises(ValueError,match='INSUFFICIENT'):
        study_plan(size)
