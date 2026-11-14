from scripts.paper_trial_monitor import observation_identity


def test_actual_date_and_financial_change_are_evidence_but_poll_clock_is_not():
    value={'checked_at':'2026-11-14 18:00:00+08:00','started_at':'2026-11-14 09:00:00+08:00',
        'fills':0,'orders':0,'observed_sessions':[],'state':'OBSERVING'}
    identity=observation_identity(value)
    assert observation_identity({**value,'checked_at':'2026-11-14 18:30:00+08:00'})==identity
    assert observation_identity({**value,'checked_at':'2026-11-15 18:00:00+08:00'})!=identity
    assert observation_identity({**value,'fills':1})!=identity
    assert observation_identity({**value,'checked_at':'2026-11-14 10:30:00+00:00'})==identity
    assert observation_identity({**value,'checked_at':'2026-11-14 16:00:00+00:00'})!=identity
