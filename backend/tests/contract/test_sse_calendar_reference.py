from datetime import date

from scripts.register_sse_calendar import reference_calendar


def test_reviewed_exchange_holidays_include_weekend_makeup_days_as_closed():
    reference = reference_calendar(); days = {row[0]: row for row in reference['rows']}
    assert len(days) == 730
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
