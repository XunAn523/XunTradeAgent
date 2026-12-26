"""Pure replay and ledger checks. No model, service, or stored observations."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json

import pytest

from platforms.trading_hub.domain.backtest import replay
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.trading_hub.domain.roundtrip_metrics import roundtrip_metrics


def run(prices, targets, *, volumes=None, position=0, replay_options=None, **overrides):
    config = ExecutionConfig.model_validate(dict(
        market="CONFIGURED_TEST", initial_cash=1000, price_limit_rate=None, quantity_step=1,
        maximum_order_quantity=10, maximum_volume_participation=1,
        slippage_bps=0, commission_rate=0, minimum_commission=1, sell_tax_rate=0,
    ) | overrides)
    bars = []
    for index, price in enumerate(prices):
        opened = datetime(2025, 1, 1, 2, tzinfo=timezone.utc) + timedelta(days=index)
        bars.append(dict(instrument_id="TEST", timeframe="1d", open=price, close=price,
                         low=price, high=price, volume=volumes[index] if volumes else 1000,
                         is_closed=True, quality_status="AVAILABLE", open_time=opened.isoformat(),
                         close_time=(opened + timedelta(hours=5)).isoformat()))
    return replay(tuple(bars), targets, config=config, initial_position=position, **(replay_options or {}))


@pytest.mark.parametrize("count,rounds,quantity,realized,unrealized,closed", [
    (3, 0, "20", "0", "18", "0"),     # two separately charged purchases
    (4, 0, "10", "38", "39", "0"),    # half of the 222 cost is realized
    (5, 1, "0", "56", "0", "56"),     # second sale closes the same cycle
])
def test_average_cost_no_forced_exit_or_double_count(count, rounds, quantity, realized, unrealized, closed):
    report = run([10, 10, 12, 15, 13][:count], [1, 1, 0, 0, None][:count])
    original = deepcopy(report)
    result = roundtrip_metrics(report)
    assert report == original
    assert result["completed_roundtrips"] == rounds
    assert result["ending_quantity"] == quantity
    assert result["realized_net_profit"] == realized
    assert result["unrealized_net_profit"] == unrealized
    assert result["closed_net_profit"] == closed
    assert result["total_fees"] == str(count - 1)
    assert result["win_rate"] == (1 if rounds else None)
    assert result["payoff_ratio"] is result["profit_factor"] is None
    assert Decimal(realized) + Decimal(unrealized) == Decimal(str(report["metrics"]["net_profit"]))
    report["metrics"]["execution_quality"] = {"completed_roundtrips": 999}
    assert roundtrip_metrics(json.loads(json.dumps(report, allow_nan=False))) == result


def test_completed_losses_win_and_breakeven_are_distinct():
    report = run([10, 10, 8, 10, 6, 10, 13, 10, 10], [1, 0, 1, 0, 1, 0, 1, 0, None], minimum_commission=0)
    result = roundtrip_metrics(report)
    assert result["completed_roundtrips"] == 4
    assert result["max_consecutive_losses"] == 2
    assert result["closed_net_profit"] == "-30"
    assert result["win_rate"] == .25
    assert result["payoff_ratio"] == 1
    assert result["profit_factor"] == .5
    assert result["calmar_ratio"] == pytest.approx(report["metrics"]["annual_return"] / .06)
    assert result["order_fill_rate"] == 1


def test_volume_cash_and_lot_constraints_are_not_interchangeable():
    report = run([10] * 6, [1, 1, 0, 0, 0, None], volumes=[1000, 0, 4, 0, 1, 1000],
                 maximum_volume_participation=".5")
    result = roundtrip_metrics(report)
    assert result["order_attempts"] == 5
    assert result["filled_orders"] == 2 and result["order_fill_rate"] == .4
    assert result["full_fills"] == result["partial_fills"] == 1
    assert result["rejected_orders"] == 3
    assert result["rejection_reasons"] == {"NO_CONFIRMED_LIQUIDITY": 2, "CASH_LOT_OR_SETTLEMENT_CONSTRAINT": 1}
    assert result["constraint_reduced_quantity"] == "98"
    assert result["liquidity_limited_quantity"] is None
    assert result["liquidity_limited_orders"] is None


def test_legacy_has_no_audit_fields_and_execution_is_unchanged():
    inputs = dict(prices=[10] * 4, targets=[1, 0, 0, None], volumes=[1000, 4, 0, 1000])
    old = run(**inputs)
    assert old == run(**inputs, replay_options={"audit_liquidity": False})
    audited = run(**inputs, replay_options={"audit_liquidity": True})
    assert audited.pop("liquidity_audit") == "volume-participation-v1"
    for row in audited["trades"] + audited["rejected"]:
        for field in ("bar_volume", "liquidity_limited_quantity", "liquidity_status"):
            row.pop(field)
    for row in audited["rejected"]:
        row.pop("requested_quantity")
    assert json.dumps(old) == json.dumps(audited)


def test_participation_counts_only_incremental_cut_after_maximum_order_cap():
    report = run([10] * 6, [1, 1, 0, 0, 0, None], volumes=[1000, 0, 4, 0, 1, 1000],
                 maximum_volume_participation=".5", replay_options={"audit_liquidity": True})
    result = roundtrip_metrics(report)
    # 100 requested, capped to 10, then to 2. The later 2-unit sale is
    # capped to 0.5 before lot rounding leaves no tradable quantity.
    assert report["trades"][0]["bar_volume"] == "4"
    assert Decimal(report["trades"][0]["liquidity_limited_quantity"]) == 8
    assert report["rejected"][0]["liquidity_status"] == "NO_CONFIRMED_LIQUIDITY"
    assert report["rejected"][0]["liquidity_limited_quantity"] is None
    assert report["rejected"][2]["requested_quantity"] == "2"
    assert result["liquidity_limited_orders"] == 2
    assert result["liquidity_limited_quantity"] == "9.5"


@pytest.mark.parametrize("cap,filled", [(1000, "99"), (10, "10")])
def test_cash_and_order_caps_are_not_volume_cuts(cap, filled):
    report = run([10, 10], [1, None], maximum_order_quantity=cap, replay_options={"audit_liquidity": True})
    quality = roundtrip_metrics(report)
    assert quality["ending_quantity"] == filled and quality["partial_fills"] == 1
    assert quality["liquidity_limited_quantity"] == "0" and quality["liquidity_limited_orders"] == 0


def test_unreachable_limit_does_not_attribute_unfilled_size_to_volume():
    report = run([10, 10], [1, None], volumes=[1000, 1],
                 replay_options={"audit_liquidity": True, "order_type": "LIMIT", "limit_price": 9})
    row = report["rejected"][0]
    assert row["reason"] == "LIMIT_NOT_REACHED" and row["liquidity_status"] == "PRICE_REJECTED"
    assert row["bar_volume"] == "1" and row["liquidity_limited_quantity"] is None
    assert roundtrip_metrics(report)["liquidity_limited_orders"] == 0


@pytest.mark.parametrize("field,value", [
    ("bar_volume", "9"), ("liquidity_limited_quantity", "1"), ("liquidity_status", "PRICE_REJECTED"),
    ("requested_quantity", "4"), ("liquidity_audit", "unknown"), ("liquidity_audit", None),
])
def test_participation_receipt_tampering_rejected(field, value):
    report = run([10, 10], [1, None], volumes=[1000, 4], replay_options={"audit_liquidity": True})
    row = report if field == "liquidity_audit" else report["trades"][0]
    if value is None:
        del row[field]
    else:
        row[field] = value
    with pytest.raises(ValueError, match="LEDGER"):
        roundtrip_metrics(report)


def test_recomputed_reduction_cannot_hide_impossible_fill():
    report = run([10, 10], [1, None], volumes=[1000, 4], replay_options={"audit_liquidity": True})
    report["trades"][0].update(bar_volume="1", liquidity_limited_quantity="9")
    with pytest.raises(ValueError, match="LEDGER"):
        roundtrip_metrics(report)


def test_no_order_and_no_loss_ratios_are_unavailable_instead_of_infinite():
    result = roundtrip_metrics(run([10, 10], [0, None]))
    assert result["completed_roundtrips"] == result["order_attempts"] == 0
    for key in ("win_rate", "payoff_ratio", "profit_factor", "calmar_ratio", "order_fill_rate"):
        assert result[key] is None
    json.dumps(result, allow_nan=False)
    rejected = roundtrip_metrics(run([10, 10], [1, None], volumes=[1, 0]))
    assert rejected["order_fill_rate"] == 0 and rejected["rejected_orders"] == 1


def test_multiplier_tax_and_partial_sale_after_a_completed_cycle():
    report = run([10, 10, 12, 10, 10, 12], [1, 0, 1, 1, 0, None],
                 contract_multiplier=2, sell_tax_rate=".01")
    result = roundtrip_metrics(report)
    # Ten units at 10 to 12, multiplier two. Each round costs 2 commission + 2.40 tax.
    assert result["completed_roundtrips"] == 1 and result["closed_net_profit"] == "35.6"
    assert result["realized_net_profit"] == "71.2" and result["unrealized_net_profit"] == "39"
    assert result["ending_quantity"] == "10"
    assert result["total_fees"] == "9.8"


def test_initial_holdings_require_their_own_cost_history():
    with pytest.raises(ValueError, match="INITIAL_POSITION_NOT_FLAT"):
        roundtrip_metrics(run([10, 10], [0, None], position=5))


def test_daily_t_plus_one_without_sale_is_still_an_open_cycle():
    bars = []
    for day in (3, 4, 5):
        opened = datetime(2025, 3, day, 1, 30, tzinfo=timezone.utc)
        bars.append(dict(instrument_id="EQUITY:CN.SSE:600519", timeframe="1d", open=10,
                         low=9.9, high=10.1, close=10, volume=1000000, is_closed=True,
                         quality_status="AVAILABLE", open_time=opened.isoformat(),
                         close_time=(opened + timedelta(hours=5, minutes=30)).isoformat()))
    report = replay(tuple(bars), [.1, None, None], config=ExecutionConfig(),
                    expected_opens=[b["open_time"] for b in bars])
    result = roundtrip_metrics(report)
    assert result["completed_roundtrips"] == 0 and result["ending_quantity"] == "10000"
    assert report["final_available"] == "10000"
    report["observations"][-1]["available"] = report["final_available"] = "0"
    with pytest.raises(ValueError, match="LEDGER"):
        roundtrip_metrics(report)


def test_rejected_order_cannot_also_have_a_fill():
    report = run([10, 10, 10], [1, 1, None], volumes=[1000, 0, 1000])
    report["rejected"][0]["index"] = report["trades"][0]["index"]
    with pytest.raises(ValueError, match="LEDGER"):
        roundtrip_metrics(report)


def test_weighted_cost_residual_is_rounded_once_and_cleared_on_flat():
    # One 3-unit buy costs 31. Two 1-unit sales each receive 9 after fees.
    open_cycle = roundtrip_metrics(run([10] * 4, [1, 0, 0, None], volumes=[100, 3, 1, 1]))
    assert open_cycle["realized_net_profit"] == "-2.67"
    assert open_cycle["unrealized_net_profit"] == "-0.33"
    flat = roundtrip_metrics(run([10] * 5, [1, 0, 0, 0, None], volumes=[100, 3, 1, 1, 1]))
    assert flat["realized_net_profit"] == flat["closed_net_profit"] == "-4"
    assert flat["unrealized_net_profit"] == "0" and flat["completed_roundtrips"] == 1


@pytest.mark.parametrize("section,key,value", [
    ("trade", "quantity", "1"), ("trade", "quantity_before", "1"), ("trade", "quantity_after", "9"),
    ("trade", "cash_before", "0"), ("trade", "cash_after", "0"), ("trade", "notional", "99"),
    ("trade", "available_after", "10"), ("trade", "price", "NaN"), ("trade", "side", "SELL"),
    ("trade", "sequence", 2), ("trade", "index", 0), ("trade", "index", 2),
    ("trade", "requested_quantity", "9"), ("trade", "quantity_policy", "AS_REQUESTED"),
    ("metrics", "total_fees", "3"), ("metrics", "trade_count", 3), ("metrics", "net_profit", 1),
    ("metrics", "final_equity", float("inf")), ("metrics", "initial_equity", 999),
    ("observation", "cash", "17"), ("observation", "quantity", "0"), ("observation", "equity", "0"),
    ("report", "final_cash", "1"), ("report", "final_position", "1"), ("report", "final_available", "1"),
])
def test_inconsistent_or_nonfinite_ledger_rejected(section, key, value):
    report = run([10, 10, 12], [1, 0, None])
    target = {"report": report, "trade": report["trades"][0],
              "metrics": report["metrics"], "observation": report["observations"][2]}[section]
    target[key] = value
    with pytest.raises(ValueError, match="LEDGER"):
        roundtrip_metrics(report)


def test_fees_cannot_be_forged_by_also_changing_the_total():
    report = run([10, 10, 12], [1, 0, None])
    report["trades"][0]["fees"] = "2"
    report["metrics"]["total_fees"] = "3"
    with pytest.raises(ValueError, match="LEDGER"):
        roundtrip_metrics(report)
