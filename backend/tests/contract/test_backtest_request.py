from uuid import uuid4

import pytest

from platforms.trading_hub.domain.backtest_contracts import BacktestRequest


@pytest.mark.parametrize("change",[
    {"revision":True},{"revision":"latest"},{"revision":0},
    {"mode":"USER_STRATEGY","scope":"FACTOR_HOLDOUT_REPLAY"},
    {"initial_position":-1},{"source_text":"print('not an execution input')"},
    {"execution":{"market":"CONFIGURED_TEST"}},
    {"execution":{"session_minutes":390}},
    {"execution":{"order_policy":"paper-gtc-residual-v1"}},
])
def test_public_backtest_rejects_ambiguous_or_unsupported_inputs(change):
    with pytest.raises(ValueError):
        BacktestRequest.model_validate({"mode":"FACTOR","resource_id":str(uuid4()),"revision":1,
            "snapshot_id":str(uuid4()),"scope":"EXPLORATORY",**change})
