from decimal import Decimal as D

import pytest

from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.trading_hub.domain.execution import (
    Account, FeeProgress, advance_session, apply_fill, affordable_buy, sellable_quantity,
    validate_order_quantity, fill_price, protective_exit,
    can_settle_sell,
)


def config(**changes):
    return ExecutionConfig.model_validate({"market": "CONFIGURED_TEST", "quantity_step": "1",
        "commission_rate": "0", "minimum_commission": "5", "sell_tax_rate": "0",
        "slippage_bps": "0", "settlement_sessions": 0, "price_limit_rate": None, **changes})


def bar(**changes):
    return {"open": "10", "high": "12", "low": "8", "close": "11", "volume": "10000", "is_closed": True, **changes}


def test_cash_quantity_fees_and_split_order_match_hand_ledger():
    cfg = config()
    initial = Account(D(1000))
    bought, progress, first = apply_fill(initial, side="BUY", quantity=20, price=10, config=cfg)
    bought, progress, second = apply_fill(bought, side="BUY", quantity=30, price=10, config=cfg, progress=progress)
    assert bought.cash == 495 and bought.quantity == bought.available == 50
    assert D(first["fees"]) + D(second["fees"]) == 5
    final, _, sold = apply_fill(bought, side="SELL", quantity=50, price=12, config=cfg)
    assert final.cash == 1090 and final.quantity == final.available == 0
    assert (final.cash / initial.cash - 1) == D("0.09")
    assert D(sold["cash_after"]) - D(sold["cash_before"]) == D(sold["notional"]) - D(sold["fees"])


def test_cumulative_commission_and_sell_tax_are_not_recharged_per_fill():
    cfg = config(commission_rate="0.01", sell_tax_rate="0.001")
    initial = Account(D(1000), D(1000), D(1000))
    after, progress, one = apply_fill(initial, side="SELL", quantity=20, price=10, config=cfg)
    after, progress, two = apply_fill(after, side="SELL", quantity=980, price=10, config=cfg, progress=progress)
    assert D(one["fees"]) + D(two["fees"]) == 110
    assert after.cash == 10890


def test_small_sale_cannot_settle_fees_by_creating_negative_cash():
    assert not can_settle_sell(D(0),D(1),D(1),config())
    assert can_settle_sell(D(4),D(1),D(1),config())


def test_t_plus_one_and_available_quantity():
    cfg = ExecutionConfig(slippage_bps=D(0))
    account = advance_session(Account(D(10000)), "2026-11-05")
    validate_order_quantity("BUY", D(100), account, cfg)
    bought, _, _ = apply_fill(account, side="BUY", quantity=100, price=10, config=cfg)
    assert bought.quantity == 100 and bought.available == 0
    with pytest.raises(ValueError, match="INSUFFICIENT_AVAILABLE"):
        apply_fill(bought, side="SELL", quantity=100, price=10, config=cfg)
    assert advance_session(bought, "2026-11-05").available == 0
    assert advance_session(bought, "2026-11-06").available == 100
    with pytest.raises(ValueError, match="backwards"):
        advance_session(bought, "2026-11-04")


def test_affordability_buy_lots_and_odd_lot_liquidation():
    cfg = ExecutionConfig()
    assert affordable_buy(D(1000), D(100), D(10), cfg) == 0
    assert affordable_buy(D(1005), D(100), D(10), cfg) == 100
    # A previous partial fill has already paid the order minimum.
    assert affordable_buy(D(1000), D(100), D(10), cfg,progress=FeeProgress(D(1000),D(5),D(0),'BUY'))==100
    account = Account(D(10000), D(150), D(150))
    assert sellable_quantity(D(150), account, cfg) == 150
    assert sellable_quantity(D(120), account, cfg) == 100
    assert sellable_quantity(D(50), account, cfg) == 50
    with pytest.raises(ValueError, match="buy lot"):
        validate_order_quantity("BUY", D(50), account, cfg)
    with pytest.raises(ValueError, match="supported range"):
        validate_order_quantity("BUY", D(1000100), account, cfg)
    with pytest.raises(ValueError, match="odd-lot"):
        validate_order_quantity("SELL", D(70), account, cfg)


@pytest.mark.parametrize("side,expected", [("BUY", "10.01"), ("SELL", "9.99")])
def test_slippage_and_tick_round_against_the_order(side, expected):
    price, reason = fill_price(side=side, order_type="MARKET", bar=bar(), config=config(slippage_bps="5"))
    assert price == D(expected) and reason is None


def test_limits_liquidity_halts_and_price_bands_are_explicit():
    assert fill_price(side="BUY", order_type="LIMIT", limit_price="9", bar=bar(), config=config())[0] == 9
    assert fill_price(side="BUY", order_type="LIMIT", limit_price="7", bar=bar(), config=config())[1] == "LIMIT_NOT_REACHED"
    assert fill_price(side="BUY", order_type="LIMIT", limit_price="9", bar=bar(), config=config(slippage_bps="5"))[1] == "SLIPPAGE_EXCEEDS_LIMIT"
    assert fill_price(side="BUY", order_type="MARKET", bar=bar(volume=None), config=config())[1] == "NO_CONFIRMED_LIQUIDITY"
    assert fill_price(side="BUY", order_type="MARKET", bar=bar(halted=True), config=config())[1] == "BAR_NOT_ELIGIBLE"
    assert fill_price(side="BUY", order_type="MARKET", bar=bar(open="11", low="11", high="11", close="11"), previous_close="10", config=config(price_limit_rate="0.1"))[1] == "OPEN_AT_UPPER_LIMIT"


def test_known_open_gaps_and_intrabar_protection_conflict():
    assert protective_exit(bar=bar(open="8", low="7"), stop_loss=9, take_profit=11) == (D(8), "STOP_GAP")
    assert protective_exit(bar=bar(), stop_loss=9, take_profit=11) == (D(9), "STOP_LOSS")
    assert protective_exit(bar=bar(open="12", high="13", close="12"), stop_loss=9, take_profit=11) == (D(12), "TAKE_PROFIT_GAP")


@pytest.mark.parametrize("changes", [{"open": "NaN"}, {"high": "5"}, {"open": "not-number"}])
def test_invalid_market_values_are_rejected(changes):
    with pytest.raises(ValueError):
        fill_price(side="BUY", order_type="MARKET", bar=bar(**changes), config=config())
