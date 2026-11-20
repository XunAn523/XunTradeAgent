from decimal import Decimal
import pytest
from platforms.trading_hub.domain.execution import FeeProgress
from platforms.trading_hub.domain.execution_contracts import paper_execution_config
from platforms.workflow_hub.domain.pa_execution_risk import entry_risk

def check(**changes):
    return entry_risk(**({'quantity':'1000','filled_quantity':'0','price':'100','stop':'99.50',
        'progress':FeeProgress(),'config':paper_execution_config(),'maximum_notional':'100000','maximum_loss':'2000'}|changes))

def test_executable_notional_rejects_gap_within_old_half_percent_tolerance():
    result=check(price='100.46')
    assert result['reason']=='PA_FILL_NOTIONAL_LIMIT' and result['projected_entry_notional']=='100460.00'

def test_estimated_stop_risk_includes_stop_slippage_entry_and_exit_fees():
    result=check(quantity='900',price='100.10',stop='97.99')
    assert result['reason']=='PA_FILL_STOP_RISK_LIMIT'
    assert Decimal(result['estimated_stop_price'])==Decimal('97.94')
    assert Decimal(result['estimated_stop_risk'])>2000
    assert Decimal(result['projected_total_fees'])>0 and result['gap_loss_guaranteed'] is False

def test_partial_fills_keep_paid_price_and_do_not_charge_minimum_commission_again():
    result=check(quantity='200',filled_quantity='100',price='100.20',progress=FeeProgress(Decimal('10000'),Decimal('5'),Decimal(0),'BUY'))
    assert result['allowed']
    assert Decimal(result['projected_entry_notional'])==20020
    # BUY commission 6.01 total, SELL commission 5.97 + tax 9.95.
    assert Decimal(result['projected_total_fees'])==Decimal('21.93')

def test_tighter_policy_and_hard_limits_both_apply():
    assert check(maximum_notional='99999')['reason']=='PA_FILL_NOTIONAL_LIMIT'
    assert check(price='100.46',maximum_notional='1000000')['reason']=='PA_FILL_NOTIONAL_LIMIT'
    assert check(maximum_loss='500')['reason']=='PA_FILL_STOP_RISK_LIMIT'
    assert check(stop='97.90',maximum_loss='20000')['reason']=='PA_FILL_STOP_RISK_LIMIT'

@pytest.mark.parametrize('fields',[{'filled_quantity':'1000'},{'filled_quantity':'-1'},{'price':'NaN'},{'maximum_loss':'0'}])
def test_invalid_risk_inputs_fail_closed(fields):
    with pytest.raises(ValueError):check(**fields)
