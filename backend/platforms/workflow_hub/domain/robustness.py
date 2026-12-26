"""Paired, descriptive checks over completed daily research segments only."""

from datetime import datetime
from decimal import Decimal, InvalidOperation
from math import isfinite
from statistics import fmean, median

WINDOW = 20
BAND = Decimal('0.02')
EXTRA_BPS = 5
IDENTITY = ('phase', 'bundle_hash', 'scope', 'disabled_role', 'decision_segment',
            'measured_bar_count', 'engine_version', 'sampling')


def _validate_pair(report, stressed, closes):
    if any(item.get('phase') not in ('train', 'selection') or item.get('feedback_allowed') is False
           or item.get('scope') != 'SYNTHETIC_TECHNICAL' for item in (report, stressed)):
        raise ValueError('ROBUSTNESS_RESEARCH_ONLY')
    if (not report.get('bundle_hash') or any(report[k] != stressed[k] for k in IDENTITY)
            or report['sampling']['timeframe'] != '1d'):
        raise ValueError('ROBUSTNESS_IDENTITY_MISMATCH')
    segment = report['decision_segment']
    size = report['measured_bar_count']
    if (type(size) is not int or not 2 <= size <= 10000 or len(closes) != size
            or segment['start'] < 0 or segment['stop'] - segment['start'] + 1 != size):
        raise ValueError('ROBUSTNESS_SEGMENT_MISMATCH')
    first = dict(report['execution_config'])
    second = dict(stressed['execution_config'])
    base_bps = Decimal(str(first.pop('slippage_bps')))
    cost_bps = Decimal(str(second.pop('slippage_bps')))
    if (first != second or not base_bps.is_finite() or not cost_bps.is_finite()
            or base_bps < 0 or cost_bps - base_bps != EXTRA_BPS):
        raise ValueError('ROBUSTNESS_COST_SCENARIO_MISMATCH')
    prices = [Decimal(str(value)) for value in closes]
    if any(not price.is_finite() or price <= 0 for price in prices):
        raise ValueError('ROBUSTNESS_CLOSE_INVALID')
    return prices


def _ledger(report):
    """Check local indices and the initial capital anchor before comparing curves."""
    size = report['measured_bar_count']
    curve = report['equity_curve']
    observations = report['observations']
    if (len(curve) != size + 1 or len(observations) != size + 1
            or any(not isfinite(v) or v <= 0 for v in curve)
            or any(o['phase'] != ('INITIAL' if i == 0 else 'CLOSE') or float(o['equity']) != curve[i]
                   for i, o in enumerate(observations))):
        raise ValueError('ROBUSTNESS_CURVE_MISMATCH')
    times = [datetime.fromisoformat(o['at']) for o in observations]
    if (any(t.utcoffset() is None for t in times) or any(a >= b for a, b in zip(times, times[1:]))
            or any(not 0 <= trade['index'] < size for trade in report['trades'])):
        raise ValueError('ROBUSTNESS_TIMELINE_INVALID')
    peak = curve[0]
    drawdown = 0.
    for value in curve:
        peak = max(peak, value)
        drawdown = min(drawdown, value / peak - 1)
    computed = {'net_profit': curve[-1] - curve[0], 'max_drawdown': drawdown,
                'trade_count': len(report['trades'])}
    if any(report['metrics'][key] != value for key, value in computed.items()):
        raise ValueError('ROBUSTNESS_METRICS_MISMATCH')
    return computed, times


def _distribution(values):
    if not values:
        return dict.fromkeys(('min', 'median', 'max', 'mean', 'positive_fraction'))
    return {'min': min(values), 'median': median(values), 'max': max(values),
            'mean': fmean(values), 'positive_fraction': sum(v > 0 for v in values) / len(values)}


def _summarize(windows):
    return {'count': len(windows), 'baseline': _distribution([a for a, _ in windows]),
            'stressed': _distribution([b for _, b in windows])}


def robustness(report: dict, stressed: dict, closes) -> dict:
    """Compare the same bundle and segment at +5 bps. No strategy receives these labels.

    An overlapping 20-session return uses 21 in-segment closes. The initial
    equity anchor at the first open has no corresponding close and is excluded.
    """
    try:
        prices = _validate_pair(report, stressed, closes)
        baseline, times = _ledger(report)
        pressure, other_times = _ledger(stressed)
    except (KeyError, TypeError, InvalidOperation, OverflowError, AttributeError) as exc:
        raise ValueError('ROBUSTNESS_INPUT_INVALID') from exc
    base = report['equity_curve'][1:]
    cost = stressed['equity_curve'][1:]
    if times != other_times or report['equity_curve'][0] != stressed['equity_curve'][0]:
        raise ValueError('ROBUSTNESS_TIMELINE_MISMATCH')
    windows = []
    groups = {'UP': [], 'RANGE': [], 'DOWN': []}
    for end in range(WINDOW, len(prices)):
        start = end - WINDOW
        change = prices[end] - prices[start]
        band = prices[start] * BAND
        label = 'UP' if change > band else 'DOWN' if change < -band else 'RANGE'
        pair = (base[end] / base[start] - 1, cost[end] / cost[start] - 1)
        if not all(isfinite(r) for r in pair):
            raise ValueError('ROBUSTNESS_RETURN_INVALID')
        windows.append(pair)
        groups[label].append(pair)
    return {
        'version': 'workflow-bundle-robustness-v1', 'scope': 'DESCRIPTIVE_ONLY',
        'phase': report['phase'], 'bundle_hash': report['bundle_hash'],
        'slippage_bps_delta': EXTRA_BPS, 'baseline': baseline, 'stressed': pressure,
        'delta': {key: pressure[key] - value for key, value in baseline.items()},
        'window_sessions': WINDOW, 'window_basis': 'OVERLAPPING_CLOSE_TO_CLOSE',
        'regime_flat_band': float(BAND), 'regime_basis': 'SAME_WINDOW_UNDERLYING_RETURN',
        'rolling_20d': _summarize(windows),
        'market_regimes': {label: _summarize(group) for label, group in groups.items()},
    }
