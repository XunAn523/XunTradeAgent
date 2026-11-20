import pytest
from platforms.agent_trading_hub.application.analysis_validation import validate_decision
from platforms.shared.kernel.errors import AgentTradeSignalInvalidError
from tests.contract.test_agent_output_validation import canonical_outputs
from platforms.agent_trading_hub.ports.analysis_engine import IncrementalAnalysisContext

def test_account_context_is_explicit_and_legacy_context_wire_identity_is_preserved():
    assert 'account_context' not in IncrementalAnalysisContext().to_dict()
    value={'quantity':'100','pending_orders':[]}
    assert IncrementalAnalysisContext(account_context=value).to_dict()['account_context']==value

async def test_pa_long_exit_requires_explicit_owned_position_context(canonical_outputs):
    snapshot,diagnosis,decision=canonical_outputs
    exit={**decision,'trade_action':'EXIT_LONG','side':'SELL','order_kind':'MARKET','stop_loss_price':None,'take_profits':[],'protection_mode':'NO_STOP'}
    with pytest.raises(AgentTradeSignalInvalidError):validate_decision(snapshot,diagnosis,exit)
    validate_decision(snapshot,diagnosis,exit,account_context={'quantity':'100','pending_orders':[]})
    with pytest.raises(AgentTradeSignalInvalidError):validate_decision(snapshot,diagnosis,exit,account_context={'quantity':'0','pending_orders':[]})

async def test_pa_cancel_cannot_reference_another_accounts_order(canonical_outputs):
    snapshot,diagnosis,decision=canonical_outputs
    cancel={**decision,'trade_action':'CANCEL_ORDER','side':None,'order_kind':'NO_TRADE','entry_price':None,
        'stop_loss_price':None,'take_profits':[],'protection_mode':'NO_STOP','cancel_order_id':'owned-order'}
    validate_decision(snapshot,diagnosis,cancel,account_context={'quantity':'0','pending_orders':[{'order_id':'owned-order'}]})
    with pytest.raises(AgentTradeSignalInvalidError):validate_decision(snapshot,diagnosis,cancel,account_context={'quantity':'0','pending_orders':[{'order_id':'foreign-order'}]})
