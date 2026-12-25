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


def test_minute_labels_and_quantity(monkeypatch):
    monkeypatch.setattr(china, '_read', lambda _url: '{"data":{"sh600519":{"m1":[["202601020931","1","2","2","1","123"]]}}}')
    result = china.TencentChinaProvider()._bars(china.ProviderBarRequest('sh600519', china.TF.M1, china.Adjustment.NONE, 30))
    assert result.rows == ('2026-01-02 09:31,1,2,2,1,12300,',)
    assert not result.history_complete
