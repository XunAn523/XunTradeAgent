from datetime import datetime,timedelta,timezone
from decimal import Decimal
from uuid import UUID
import pytest
from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.workflow_hub.domain.pa_plans import PAPlan,check_plan

ACCOUNT='00000000-0000-0000-0000-000000000010'
NOW=datetime(2026,11,20,tzinfo=timezone.utc)

def context(**changes):return {'account_id':ACCOUNT,'instrument_id':'EQUITY:CN.SSE:600519','quantity':'0','available_cash':'1000000','pending_orders':[],**changes}
def plan(ctx=None,**changes):
    ctx=ctx or context()
    return PAPlan.model_validate({'account_id':ACCOUNT,'instrument_id':ctx['instrument_id'],'snapshot_id':'00000000-0000-0000-0000-000000000011',
        'snapshot_hash':'a'*64,'account_context_hash':canonical_hash(ctx),'action':'ENTER_LONG','quantity':'100','reference_price':'10',
        'stop_loss_price':'9','take_profit_price':'12','valid_until':NOW+timedelta(hours=1),**changes})

@pytest.mark.parametrize('changes',[{'environment':'LIVE'},{'action':'ENTER_SHORT'},{'quantity':'-100'},
    {'stop_loss_price':None},{'quantity':'101'},{'stop_loss_price':'10'},{'take_profit_price':'8'},
    {'limit_price':'10.001','order_type':'LIMIT'},{'limit_price':'10'},{'action':'NO_TRADE'},
    {'action':'EXIT_LONG'},{'order_type':'BREAKOUT'},{'arbitrary':True}])
def test_pa_rejects_unsupported_or_ambiguous_intents(changes):
    with pytest.raises(ValueError):plan(**changes)

def test_context_hash_current_holdings_risk_and_expiry_are_authoritative():
    ctx=context();item=plan(ctx);check_plan(item,ctx,NOW)
    for changed in (context(quantity='100'),context(available_cash='1'),context(pending_orders=[{'order_id':ACCOUNT}])):
        with pytest.raises(ValueError,match='CONTEXT_DIFFERS'):check_plan(item,changed,NOW)
    with pytest.raises(ValueError,match='EXPIRED'):check_plan(item,ctx,NOW+timedelta(hours=2))
    with pytest.raises(ValueError,match='RISK_LIMIT'):check_plan(plan(ctx,quantity='3000'),ctx,NOW)

def test_pa_reductions_closes_and_cancellation_never_open_short_exposure():
    ctx=context(quantity='500')
    for action,quantity in [('REDUCE_LONG','100'),('EXIT_LONG','500')]:
        check_plan(plan(ctx,action=action,quantity=quantity,stop_loss_price=None,take_profit_price=None),ctx,NOW)
    with pytest.raises(ValueError,match='FULL_POSITION'):check_plan(plan(ctx,action='EXIT_LONG',quantity='100',stop_loss_price=None,take_profit_price=None),ctx,NOW)
    pending=context(pending_orders=[{'order_id':ACCOUNT}])
    cancel=plan(pending,action='CANCEL_ORDER',quantity='0',stop_loss_price=None,take_profit_price=None,cancel_order_id=ACCOUNT)
    check_plan(cancel,pending,NOW)
    with pytest.raises(ValueError,match='NOT_OWNED'):check_plan(cancel.model_copy(update={'cancel_order_id':UUID('00000000-0000-0000-0000-000000000001')}),pending,NOW)
