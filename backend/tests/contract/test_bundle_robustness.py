"""The stress replay uses the trading engine and only synthetic daily bars."""

from copy import deepcopy
from datetime import date, timedelta

import pytest

from platforms.trading_hub.domain.backtest import replay
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.workflow_hub.domain.robustness import robustness


def pair(n=25):
    closes = ([100] * 20 + [103, 102, 100, 98, 97])[:n]
    bars = []
    day = date(2025, 3, 3)
    for price in closes:
        while day.weekday() >= 5:
            day += timedelta(days=1)
        bars.append({'instrument_id': 'SYNTHETIC', 'timeframe': '1d',
                     'open_time': day.isoformat() + 'T09:30:00+08:00',
                     'close_time': day.isoformat() + 'T15:00:00+08:00',
                     'is_closed': True, 'quality_status': 'AVAILABLE',
                     'open': 100, 'low': 95, 'high': 105, 'close': price, 'volume': 1000000})
        day += timedelta(days=1)

    def run(bps):
        config = ExecutionConfig(market='CONFIGURED_TEST', slippage_bps=bps)
        result = replay(tuple(bars), [.25] + [None] * (n - 3) + [0, None], config=config)
        result.update(bundle_hash='a' * 64, phase='selection', disabled_role=None, measured_bar_count=n,
                      decision_segment={'start': 43, 'stop': 43 + n - 1}, scope='SYNTHETIC_TECHNICAL')
        return result

    return run(5), run(10), closes


def test_stress_reconciles_actual_replays_and_groups_close_to_close_windows():
    base, stress, prices = pair()
    original = deepcopy((base, stress, prices))
    result = robustness(base, stress, prices)
    for field in ('net_profit', 'max_drawdown', 'trade_count'):
        assert result['baseline'][field] == base['metrics'][field]
        assert result['stressed'][field] == stress['metrics'][field]
        assert result['delta'][field] == stress['metrics'][field] - base['metrics'][field]
    assert result['delta']['net_profit'] < 0
    assert result['rolling_20d']['count'] == 5
    groups = result['market_regimes']
    assert {k: v['count'] for k, v in groups.items()} == {'UP': 1, 'RANGE': 3, 'DOWN': 1}
    for name, report in (('baseline', base), ('stressed', stress)):
        curve = report['equity_curve'][1:]
        returns = sorted(curve[i + 20] / curve[i] - 1 for i in range(5))
        summary = result['rolling_20d'][name]
        assert summary['median'] == returns[2]
        assert summary['mean'] == pytest.approx(sum(returns) / len(returns))
        assert summary['min'] == returns[0] and summary['max'] == returns[-1]
        assert summary['positive_fraction'] == sum(v > 0 for v in returns) / 5
        assert groups['UP'][name]['mean'] == curve[20] / curve[0] - 1
    assert original == (base, stress, prices)
    assert robustness(*original) == result


def test_train_windows_do_not_borrow_prior_close_or_include_a_partial_window():
    base, stress, prices = pair(20)
    base['phase'] = stress['phase'] = 'train'
    result = robustness(base, stress, prices)
    assert result['rolling_20d']['count'] == 0
    assert result['rolling_20d']['baseline']['median'] is None
    assert result['market_regimes']['RANGE']['stressed']['positive_fraction'] is None
    single = robustness(*pair(21))
    assert single['rolling_20d']['count'] == single['market_regimes']['UP']['count'] == 1
    assert single['market_regimes']['DOWN']['baseline']['mean'] is None


@pytest.mark.parametrize('mutation', [
    lambda a, b, p: a.update(phase='holdout'),
    lambda a, b, p: b.update(phase='holdout'),
    lambda a, b, p: b.update(phase='train'),
    lambda a, b, p: b.update(disabled_role='ENTRY'),
    lambda a, b, p: b.update(bundle_hash='b' * 64),
    lambda a, b, p: b.update(decision_segment={'start': 44, 'stop': 68}),
    lambda a, b, p: b['execution_config'].update(commission_rate='0'),
    lambda a, b, p: b['execution_config'].update(slippage_bps='11'),
    lambda a, b, p: b['observations'][-1].update(at='2026-02-01T15:00:00+08:00'),
    lambda a, b, p: b['trades'][0].update(index=-1),
    lambda a, b, p: a['metrics'].update(trade_count=0),
    lambda a, b, p: a['equity_curve'].pop(),
    lambda a, b, p: p.pop(),
    lambda a, b, p: p.append(10),
    lambda a, b, p: p.__setitem__(3, float('nan')),
])
def test_refuses_unpaired_or_out_of_scope_replays(mutation):
    args = pair()
    mutation(*args)
    with pytest.raises(ValueError, match='ROBUSTNESS_'):
        robustness(*args)
