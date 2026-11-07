from datetime import datetime, timezone
import pytest
from scripts.synthetic_paper_feed import closed_bars, validate_target, SOURCE


def test_feed_uses_only_closed_official_sessions_and_never_future_or_holiday():
    before = closed_bars(datetime.fromisoformat('2026-11-09T14:59:59+08:00'))
    after = closed_bars(datetime.fromisoformat('2026-11-09T15:00:00+08:00'))
    weekend = closed_bars(datetime.fromisoformat('2026-11-08T23:59:59+08:00'))
    assert before == weekend and len(after) == len(before) + 1
    assert after[-1].source == SOURCE and 'SYNTHETIC' in SOURCE.provider_schema_version
    assert after[-1].close_time.isoformat() == '2026-11-09T15:00:00+08:00'
    assert not any(b.open_time.date().isoformat() == '2026-10-01' for b in after)
    assert after == closed_bars(datetime(2026, 11, 9, 7, tzinfo=timezone.utc))
    assert all(b.low <= b.open <= b.high and b.volume == 1000000 for b in after)


@pytest.mark.parametrize('url', ['postgresql://localhost/xuntradeagent', 'postgresql://remote/xuntradeagent_paper_synthetic_0123456789ab',
    'postgresql://localhost/xuntradeagent_paper_synthetic_0123456789ab_extra'])
def test_original_or_remote_database_is_rejected(url):
    with pytest.raises(ValueError): validate_target(url)


def test_explicit_isolated_target_is_required():
    assert validate_target('postgresql://127.0.0.1:55434/xuntradeagent_paper_synthetic_0123456789ab') == 'xuntradeagent_paper_synthetic_0123456789ab'
    with pytest.raises(ValueError): closed_bars(datetime(2026,11,7))
    with pytest.raises(ValueError, match='expired'): closed_bars(datetime(2027,1,1,tzinfo=timezone.utc))
