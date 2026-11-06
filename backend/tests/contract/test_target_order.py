from decimal import Decimal as D

import pytest

from platforms.trading_hub.domain.execution import Account,FeeProgress
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig
from platforms.trading_hub.domain.target_order import PendingOrder,target_order

CONFIG=ExecutionConfig()
ENTER={'state':'SUCCEEDED','action':'ENTER_LONG','target_exposure':'.2'}
EXIT={'state':'SUCCEEDED','action':'EXIT_LONG','target_exposure':'0'}


def test_target_is_covered_by_actual_fills_and_accepted_residuals():
    first=target_order(ENTER,Account(D('1000000')),(),D('10'),CONFIG)
    assert first['state']=='ORDER' and first['side']=='BUY' and first['quantity']=='20000'
    waiting=target_order(ENTER,Account(D('1000000')),(PendingOrder('BUY',D('20000'),CONFIG),),D('10'),CONFIG)
    assert waiting['reason']=='TARGET_ALREADY_COVERED'
    partial=target_order(ENTER,Account(D('899995'),D('10000'),D('10000')),(PendingOrder('BUY',D('10000'),CONFIG),),D('10'),CONFIG)
    assert partial['reason']=='CONFLICTING_PENDING_ORDERS'  # Fees move the rounded target below the outstanding residual.
    filled=target_order(ENTER,Account(D('799995'),D('20000'),D('20000')),(),D('10'),CONFIG)
    assert filled['state']=='ORDER' and filled['side']=='SELL' and filled['quantity']=='100'


def test_pending_manual_and_protective_exits_reduce_the_same_account_delta():
    pending=(PendingOrder('SELL',D('300'),CONFIG),PendingOrder('SELL',D('200'),CONFIG))
    result=target_order(EXIT,Account(D('1000'),D('1000'),D('500'),(('2025-01-02',D('500')),),'2025-01-02'),pending,D('10'),CONFIG)
    assert result['quantity']=='500' and result['side']=='SELL' and result['projected_quantity']=='500'
    # T+1 remains a fill-time check; the next-session exit can cover unsettled shares.
    full=target_order(EXIT,Account(D('1000'),D('137'),D('137')),(),D('10'),CONFIG)
    assert full['quantity']=='137'


def test_conflicting_pending_and_unavailable_signals_do_not_send_new_orders():
    account=Account(D('1000'),D('100'),D('100'))
    assert target_order(EXIT,account,(PendingOrder('BUY',D('100'),CONFIG),),D('10'),CONFIG)['reason']=='CONFLICTING_PENDING_ORDERS'
    assert target_order(EXIT,account,(PendingOrder('SELL',D('200'),CONFIG),),D('10'),CONFIG)['reason']=='PENDING_POSITION_RECONCILIATION_REQUIRED'
    assert target_order({'state':'UNAVAILABLE'},account,(),D('10'),CONFIG)['reason']=='SIGNAL_NOT_AVAILABLE'
    assert target_order({'state':'SUCCEEDED','action':'HOLD'},account,(),D('10'),CONFIG)['reason']=='NO_TARGET_CHANGE'


def test_pending_cash_uses_its_frozen_cost_profile_and_cumulative_fee_progress():
    old=CONFIG.model_copy(update={'minimum_commission':D('90')})
    pending=PendingOrder('BUY',D('100'),old,FeeProgress(D('1000'),D('90'),D(0),'BUY'))
    result=target_order({'state':'SUCCEEDED','action':'ENTER_LONG','target_exposure':'1'},Account(D('3000')),(pending,),D('10'),CONFIG)
    assert D(result['available_cash'])==D('1899.45') and result['quantity']=='100'
    unfunded=target_order(ENTER,Account(D('100')),(),D('100'),CONFIG)
    assert unfunded['state']=='NO_ACTION'


@pytest.mark.parametrize('exposure',['-1','1.1','NaN','Infinity'])
def test_invalid_exposure_cannot_become_a_cash_order(exposure):
    with pytest.raises(ValueError):target_order({**ENTER,'target_exposure':exposure},Account(D('1000')),(),D('10'),CONFIG)
