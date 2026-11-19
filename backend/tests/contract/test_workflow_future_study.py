from platforms.workflow_hub.domain.study import future_study_plan


def test_all_exposed_rows_are_known_research_and_new_holdout_requires_fifty_nine_future_sessions():
    plan=future_study_plan(330,declared_at='2026-11-19T15:00:00+00:00',known_last_close='2026-11-19T07:00:00+00:00')
    assert plan['research_prefix_stop']==330
    assert plan['segments']['selection']['stop']==328
    assert plan['segments']['holdout']=={'start':331,'stop':388}
    assert plan['segments']['selection']['stop']+plan['label_horizon']<330
    assert plan['future_holdout']['session_count']==59 and not plan['future_holdout']['reuse_exposed_holdout']
    assert plan['limits']['backtests']==24
