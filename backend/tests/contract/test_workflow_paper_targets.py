from decimal import Decimal

import pytest

from platforms.trading_hub.domain.execution import Account
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.workflow_hub.domain.paper_targets import execution_plan,validate_target


def test_target_uses_next_open_actual_equity_and_protection_wins():
    config=ExecutionConfig();account=Account(Decimal('1000000'),Decimal(0),Decimal(0))
    bar={'open':'20','high':'20.2','low':'19.9','close':'20','volume':'1000000','is_closed':True}
    target={'target_exposure':'.25','stop_loss_price':'19.5','take_profit_price':'20.9'}
    plan=execution_plan(account,bar,target,config)
    assert plan['quantity']=='12500' and plan['source_type']=='QUANT_STRATEGY'
    account=Account(Decimal('750000'),Decimal('12500'),Decimal('12500'))
    gap={**bar,'open':'19.2','high':'19.3','low':'19.1','close':'19.2'}
    exit_=execution_plan(account,gap,target,config)
    assert exit_['source_type']=='PROTECTION' and exit_['quantity']=='12500' and exit_['timing']=='OPEN'
    assert execution_plan(account,bar,target,config,allow_target=False)['state']=='NO_ACTION'
    assert execution_plan(account,gap,target,config,allow_target=False)['source_type']=='PROTECTION'


@pytest.mark.parametrize('values',[('.26','19.5','20.9','20'),('.25','18','20.9','20'),('.25','20','21','20')])
def test_raw_protection_levels_keep_frozen_risk_bounds(values):
    with pytest.raises(ValueError):validate_target(*values)
