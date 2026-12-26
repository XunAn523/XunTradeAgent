from datetime import date

from scripts.register_sse_calendar import reference_calendar


def test_reviewed_exchange_holidays_include_weekend_makeup_days_as_closed():
    reference = reference_calendar(); days = {row[0]: row for row in reference['rows']}
    assert len(days) == 1095
    assert sum(row[4] for day, row in days.items() if day.year == 2027) == 243
    assert sum(row[4] for day, row in days.items() if day.year == 2025) == 243
    assert sum(row[4] for day, row in days.items() if day.year == 2026) == 242
    for value in ('2025-01-01','2025-01-28','2025-02-04','2025-02-08','2025-10-08',
            '2026-02-14','2026-02-23','2026-05-09','2026-09-25','2026-10-07','2026-10-10'):
        row = days[date.fromisoformat(value)]
        assert not row[4] and row[2] is None and row[3] is None
    for value in ('2025-01-02','2025-02-05','2025-10-09','2026-01-05','2026-02-24','2026-10-08'):
        row = days[date.fromisoformat(value)]
        assert row[4] and row[2].hour == 9 and row[2].minute == 30 and row[3].hour == 15
    assert reference_calendar()['version'] == reference['version']


def test_versioned_calendar_continuity_and_cross_year_holdout():
    from datetime import datetime
    from scripts.register_sse_calendar import horizon, LEGACY_VERSION
    from scripts.synthetic_paper_feed import closed_bars
    from platforms.workflow_hub.domain.future_holdout import future_spec
    from platforms.workflow_hub.domain.study import future_study_plan
    from platforms.factor_hub.domain.mining_contracts import canonical_hash

    legacy, ref = reference_calendar(through=2026), reference_calendar()
    assert legacy['version'] == LEGACY_VERSION and ref['rows'][:730] == legacy['rows']
    now = datetime.fromisoformat('2026-12-26T16:00:00+08:00')
    assert horizon(legacy, now)['state'] == 'INSUFFICIENT'
    assert horizon(ref, now)['remaining'] == 247
    assert horizon(ref, ref['effective_to'])['state'] == 'EXPIRED'
    assert horizon(ref, datetime.fromisoformat('2027-09-01T00:00:00+08:00'))['state'] == 'RENEW_SOON'
    trading = {r[0].isoformat() for r in ref['rows'] if r[4]}
    for day in ('01-01','01-31','02-05','02-12','02-14','04-05','05-05','05-08','06-09','09-15','09-26','10-07','10-09'):
        assert '2027-'+day not in trading
    for day in ('01-04','02-15','04-06','05-06','06-10','09-16','10-08'):
        assert '2027-'+day in trading
    rows = [r.to_dict() for r in closed_bars(now, through=2026)[-300:]]
    assert rows == [r.to_dict() for r in closed_bars(now)[-300:]]
    plan = future_study_plan(300, declared_at=now.isoformat(), known_last_close=rows[-1]['close_time'])
    design = dict(plan=plan, plan_hash=canonical_hash(plan), snapshot_id='known', snapshot_hash='a'*64)
    sessions = [dict(open_at=r[2], close_at=r[3], is_trading_day=r[4]) for r in ref['rows']]
    spec = future_spec(design, rows, {'effective_to':ref['effective_to'].isoformat()}, sessions,
                       selected_at=now, bundle_hash='b'*64)
    assert spec['last_future_close'] == horizon(ref, now)['holdout_end'] == '2027-03-29T15:00:00+08:00'
