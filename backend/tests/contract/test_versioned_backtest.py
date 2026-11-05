from copy import deepcopy
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.trading_hub.domain.backtest import replay
from platforms.trading_hub.domain.performance import performance_metrics, periods_per_year


def bars(opens, closes=None):
    start = datetime(2026, 11, 2, 1, 30, tzinfo=timezone.utc)
    closes = closes or opens
    return tuple({"instrument_id": "EQUITY:CN.SSE:600519", "timeframe": "1d",
        "open_time": (start+timedelta(days=i)).isoformat(), "close_time": (start+timedelta(days=i,hours=5,minutes=30)).isoformat(),
        "open": str(open_), "close": str(close), "high": str(max(open_, close)+2), "low": str(min(open_, close)-2),
        "volume": "100000", "is_closed": True, "quality_status": "AVAILABLE"} for i, (open_, close) in enumerate(zip(opens, closes)))


def config(**changes):
    return ExecutionConfig.model_validate({"market": "CONFIGURED_TEST", "quantity_step": "1",
        "commission_rate": "0", "minimum_commission": "5", "sell_tax_rate": "0",
        "slippage_bps": "0", "settlement_sessions": 0, "price_limit_rate": None, **changes})


def test_next_open_replay_reconciles_fixed_cash_flow_and_metrics():
    result = replay(bars([10, 10, 12]), [0.5, 0, 0], config=config(), initial_cash=1000)
    assert Decimal(result["final_cash"]) == 1090 and result["final_position"] == "0"
    assert result["metrics"]["total_return"] == pytest.approx(0.09)
    assert Decimal(result["metrics"]["total_fees"]) == 10
    assert [(row["signal_index"], row["index"], row["price"]) for row in result["trades"]] == [(0, 1, "10"), (1, 2, "12")]
    assert result["equity_curve"][0] == 1000


def test_initial_position_and_initial_loss_are_included():
    result = replay(bars([10, 9, 9.9], [9, 9, 9.9]), [None]*3, config=config(), initial_cash=0, initial_position=100)
    assert result["metrics"]["initial_equity"] == 1000
    assert result["metrics"]["max_drawdown"] == pytest.approx(-0.1)
    assert result["final_position"] == "100" and not result["trades"]


def test_future_market_change_does_not_change_earlier_fills():
    first = replay(bars([10, 10, 12, 13]), [0.5, 0.5, 0, 0], config=config(), initial_cash=1000)
    second = replay(bars([10, 10, 12, 100]), [0.5, 0.5, 0, 0], config=config(), initial_cash=1000)
    assert [trade for trade in first["trades"] if trade["index"] < 3] == [trade for trade in second["trades"] if trade["index"] < 3]
    assert first["observations"][:4] == second["observations"][:4]


def test_t_plus_one_no_same_bar_protection_and_verified_calendar():
    rows = tuple({**bar, "high": "11", "low": "9"} for bar in bars([10, 10, 10]))
    cfg = ExecutionConfig(minimum_commission="0", commission_rate="0", sell_tax_rate="0", slippage_bps="0")
    result = replay(rows, [1, 1, 1], config=cfg, initial_cash=1000,
                    expected_opens=[bar["open_time"] for bar in rows], stop_loss="9", take_profit="11")
    assert [trade["index"] for trade in result["trades"]] == [1, 2]
    assert result["trades"][1]["reason"] == "STOP_LOSS"
    assert result["trades"][1]["timing"] == "INTRABAR_UNORDERED"
    with pytest.raises(ValueError, match="VERIFIED_CALENDAR"):
        replay(rows, [1]*3, config=cfg)
    with pytest.raises(ValueError, match="CALENDAR_GAP"):
        replay(rows, [1]*3, config=cfg, expected_opens=[bar["open_time"] for bar in rows[:2]])


@pytest.mark.parametrize("timeframe,expected", [("1m",60480),("1h",1008),("1d",252),("1month",12)])
def test_sampling_follows_timeframe_and_declared_calendar(timeframe, expected):
    assert periods_per_year(timeframe, annual_sessions=252, session_minutes=240) == expected


def test_metrics_distinguish_constant_insufficient_and_nonfinite_ranges():
    assert performance_metrics([100,100,100], annual_periods=252)["risk_status"] == "ZERO_VARIANCE"
    assert performance_metrics([100,100,100], annual_periods=252)["sharpe"] is None
    assert performance_metrics([100,101], annual_periods=252)["risk_status"] == "INSUFFICIENT_SAMPLES"
    extreme = performance_metrics([1e-300, 1e300], annual_periods=252)
    assert extreme["total_return"] is None and extreme["risk_status"] == "NUMERIC_UNAVAILABLE"


def test_invalid_or_unsupported_replay_inputs_fail_explicitly():
    rows = bars([10, 11])
    with pytest.raises(ValueError, match="short initial"):
        replay(rows, [0,0], config=config(), initial_position=-1)
    with pytest.raises(ValueError, match="target exposures"):
        replay(rows, [-1,0], config=config())
    with pytest.raises(ValueError, match="execution input"):
        replay(rows, [0,float("nan")], config=config())
    changed = deepcopy(list(rows))
    changed[0]["is_closed"] = False
    with pytest.raises(ValueError, match="closed bars"):
        replay(tuple(changed), [0,0], config=config())


def test_daily_order_sizes_respect_declared_volume_participation():
    rows = tuple({**bar, "volume": "100"} for bar in bars([10,10]))
    result = replay(rows, [0.5,0], config=config(), initial_cash=1000)
    assert Decimal(result["final_position"]) == 5
    assert result["trades"][0]["quantity_policy"] == "REDUCED_BY_CONSTRAINT"
    assert result["trades"][0]["requested_quantity"] == "50"


def test_decisions_observe_actual_fills_and_cash_then_execute_on_next_bar():
    from platforms.strategy_hub.domain.evaluator import PreparedStrategy
    from tests.contract.test_user_strategy_evaluator import definition
    rows = bars([10,10,12,12])
    engine = PreparedStrategy(definition(entry_long="ctx.position() == 0", exit_long="ctx.position() > 0"), rows)
    def decision(index, account):
        return engine.evaluate(index, quantity=account.quantity, cash=account.cash)
    result = replay(rows, None, config=config(), initial_cash=1000, decision=decision)
    assert result["decisions"][1]["action"] == "EXIT_LONG"
    assert result["decisions"][1]["position_quantity"] == "50"
    assert Decimal(result["decisions"][1]["cash"]) == 495
    assert [trade["side"] for trade in result["trades"][:2]] == ["BUY", "SELL"]
    assert result["trades"][1]["index"] == 2
    assert Decimal(result["observations"][3]["cash"]) == 1090


def test_unavailable_decision_does_not_place_order_or_erase_existing_protection():
    def decision(index, account):
        if index == 0:
            return {"state":"SUCCEEDED", "target_exposure":.5,"stop_loss_price":9}
        return {"state":"UNAVAILABLE", "reason":"WARMUP_REQUIRED"}
    result = replay(bars([10,10,10]), None, config=config(), initial_cash=1000, decision=decision)
    assert [trade["reason"] for trade in result["trades"]] == ["TARGET_EXPOSURE","STOP_LOSS"]
    assert result["trades"][1]["index"] == 2


@pytest.mark.parametrize("timeframe,expected", [("1m",60480),("1h",1008),("1d",252),("1month",12)])
def test_replay_report_samples_its_actual_timeframe(timeframe,expected):
    rows = tuple({**bar,"timeframe":timeframe} for bar in bars([10,10,10]))
    result = replay(rows,[0,0,0],config=config())
    assert result["sampling"]["timeframe"] == timeframe
    assert result["metrics"]["annual_periods"] == expected


def test_mixed_scopes_or_invalid_callback_fail_before_replay():
    rows = bars([10,10])
    with pytest.raises(ValueError,match="single instrument"):
        replay((rows[0],{**rows[1],"timeframe":"1h"}),[0,0],config=config())
    with pytest.raises(ValueError,match="supported signal state"):
        replay(rows,None,config=config(),decision=lambda *_:{"state":"FAILED"})


def test_prepared_strategy_caches_indicators_without_changing_prefix_results():
    from platforms.strategy_hub.domain.evaluator import PreparedStrategy,evaluate_definition
    from tests.contract.test_user_strategy_evaluator import definition
    rows=bars([10,11,12,13,14,15])
    source=definition(entry_long="ctx.close > ctx.ema(2)")
    evaluator=PreparedStrategy(source,rows)
    for index in range(len(rows)):
        cached=evaluator.evaluate(index,quantity=0,cash=1000)
        prefix=evaluate_definition(source,rows[:index+1],quantity=0,cash=1000)
        assert {k:v for k,v in cached.items() if k!='operations'} == {k:v for k,v in prefix.items() if k!='operations'}
