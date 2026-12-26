from datetime import datetime, timezone
from decimal import Decimal

import pytest

from platforms.data_hub.adapters.providers.tencent_public import china
from platforms.data_hub.domain.data_use import DataUse, source_policy
from platforms.data_hub.ports.market_data_provider import ProviderTradeTapeRequest


def test_tape_has_exchange_day_and_sequence_and_never_invents_missing_pages(monkeypatch):
    replies = iter([
        'v_detail_time_sh600519=[20260102,"09:30:00~09:32:00|09:32:03~09:45:00|09:45:03~09:49:00"]',
        'v_detail_data_sh600519=[1,"71/09:32:03/10/0/2/2000/B"]',
        'v_detail_data_sh600519=[2,"141/09:45:03/11/0/1/1100/S"]',
    ])
    monkeypatch.setattr(china, '_read', lambda _url: next(replies))
    provider = china.TencentChinaProvider()
    result = provider._tape(ProviderTradeTapeRequest('sh600519', 100))
    assert [t.sequence for t in result.trades] == [72, 142]
    assert result.trades[0].quantity == Decimal('200')
    assert result.trades[0].observed_at == datetime(2026, 1, 2, 1, 32, 3, tzinfo=timezone.utc)
    assert result.trades[-1].side == 'SELL'
    monkeypatch.setattr(china, '_read', lambda _url: '')
    assert not provider._tape(ProviderTradeTapeRequest('bj920000', 100)).trades
    assert DataUse.ORDER_INTENT not in source_policy(provider.provider_id).uses


def test_malformed_data_never_turns_into_fake_ticks(monkeypatch):
    monkeypatch.setattr(china, '_read', lambda _url: 'unexpected()')
    with pytest.raises(china.UpstreamSchemaInvalidError):
        china.TencentChinaProvider()._tape(ProviderTradeTapeRequest('sz000001', 100))
    with pytest.raises(china.UpstreamSchemaInvalidError):
        china._print('1/09:30:00/NaN/0/100/0/M', '20260102')


def test_tape_keeps_zero_lot_print_without_inventing_a_share_count(monkeypatch):
    replies = iter([
        'v_detail_time_sh688545=[20261225,"14:52:20~14:52:23"]',
        'v_detail_data_sh688545=[0,"2450/14:52:20/54.30/0.00/2/8417/B|2451/14:52:23/54.30/0.00/0/2443/S"]',
    ])
    monkeypatch.setattr(china, '_read', lambda _url: next(replies))
    page = china.TencentChinaProvider()._tape(ProviderTradeTapeRequest('sh688545', 100))
    normal, partial = page.trades
    assert normal.sequence == 2451 and normal.quantity == Decimal('200')
    assert partial.sequence == 2452 and partial.quantity is None
    assert partial.observed_at == datetime(2026, 12, 25, 6, 52, 23, tzinfo=timezone.utc)
    assert partial.price == Decimal('54.30') and partial.side == 'SELL'
    assert '2451/14:52:23/54.30/0.00/0/2443/S' in page.raw_response


@pytest.mark.parametrize('raw', [
    '433/14:15:44/13.34/0.00/0/441/S',
    '456/14:25:47/13.35/0.00/0/360/B',
    '1361/14:48:44/35.13/0.00/0/1405/S',
    '1416/14:54:23/35.02/0.00/0/1400/S',
])
def test_other_observed_zero_lot_prints_have_unknown_quantity(raw):
    assert china._print(raw, '20261225').quantity is None


@pytest.mark.parametrize('fields', [
    '0.00/0/0/S', '0.00/0/-1/S', '0.00/0//S', '0.00/0/NaN/S', '0.00/0/1000/S',
    '0.00/0/2000/B', '0.00/0/320/X', '0.00/-1/350/B', 'bad/0/100/B', '0.00/NaN/350/B',
])
def test_zero_lot_exception_does_not_accept_unreliable_rows(fields):
    with pytest.raises(china.UpstreamSchemaInvalidError):
        china._print(f'1/09:30:00/10.00/{fields}', '20261225')


def test_minute_labels_and_quantity(monkeypatch):
    monkeypatch.setattr(china, '_read', lambda _url: '{"data":{"sh600519":{"m1":[["202601020931","1","2","2","1","123"]]}}}')
    result = china.TencentChinaProvider()._bars(china.ProviderBarRequest('sh600519', china.TF.M1, china.Adjustment.NONE, 30))
    assert result.rows == ('2026-01-02 09:31,1,2,2,1,12300,',)
    assert not result.history_complete
