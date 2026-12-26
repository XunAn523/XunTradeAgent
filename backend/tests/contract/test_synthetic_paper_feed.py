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
    with pytest.raises(ValueError, match='expired'): closed_bars(datetime(2027,1,1,tzinfo=timezone.utc),through=2026)
    with pytest.raises(ValueError, match='expired'): closed_bars(datetime(2028,1,1,tzinfo=timezone.utc))
    assert closed_bars(datetime(2027,1,4,7,tzinfo=timezone.utc))[-1].open_time.year == 2027


def test_predeclared_second_stream_preserves_original_exact_values():
    from decimal import Decimal
    import math
    now=datetime.fromisoformat('2026-11-19T15:00:00+08:00')
    original=closed_bars(now)
    alternate=closed_bars(now,instrument_id='EQUITY:CN.SSE:600036')
    assert len(original)==len(alternate) and original!=alternate
    for index,(old,new) in enumerate(zip(original,alternate)):
        assert old.close==Decimal(str(10+index*.03+math.sin(index/8)*.4)).quantize(Decimal('.01'))
        assert old.source==new.source==SOURCE and old.open_time==new.open_time
        assert new.instrument_id=='EQUITY:CN.SSE:600036'
    with pytest.raises(ValueError,match='predeclared'):
        closed_bars(now,instrument_id='EQUITY:CN.SSE:600000')


def test_workflow_lab_url_needs_explicit_opt_in_and_stays_loopback():
    url='postgresql://127.0.0.1/xuntradeagent_test_'+'a'*32
    with pytest.raises(ValueError):validate_target(url)
    assert validate_target(url,allow_workflow=True)=='xuntradeagent_test_'+'a'*32
    with pytest.raises(ValueError):validate_target(url.replace('127.0.0.1','remote.invalid'),allow_workflow=True)
