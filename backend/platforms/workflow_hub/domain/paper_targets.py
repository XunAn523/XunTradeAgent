"""Next-open target sizing and aggregate protection share the backtest arithmetic."""
from decimal import Decimal,ROUND_FLOOR

from platforms.trading_hub.domain.execution import number,rounded,protective_exit

BUNDLE_PAPER_BROKER='workflow_bundle_paper_v1'


def validate_target(exposure,stop,profit,quote):
    exposure,stop,profit,quote=map(number,(exposure,stop,profit,quote))
    epsilon=Decimal('0.000000000001')
    if (not 0<=exposure<=Decimal('.25') or not 0<stop<quote<profit
            or not Decimal('.005')-epsilon<=(quote-stop)/quote<=Decimal('.05')+epsilon
            or not Decimal('.01')-epsilon<=(profit-quote)/quote<=Decimal('.10')+epsilon):
        raise ValueError('WORKFLOW_TARGET_RISK_INVALID')


def execution_plan(account,bar,target,config,*,allow_target=True):
    exposure=number(target['target_exposure'])
    if not 0<=exposure<=Decimal('.25'):raise ValueError('WORKFLOW_TARGET_EXPOSURE_INVALID')
    trigger,reason=(None,None)
    if account.quantity:
        trigger,reason=protective_exit(bar=bar,stop_loss=target['stop_loss_price'],take_profit=target['take_profit_price'])
    if trigger is not None:
        side,wanted,kind='SELL',account.quantity,'PROTECTION'
    elif allow_target:
        equity=account.cash+account.quantity*number(bar['open'])*config.contract_multiplier
        desired=rounded(exposure*equity/(number(bar['open'])*config.contract_multiplier),config.quantity_step,ROUND_FLOOR)
        delta=desired-account.quantity
        side,wanted,kind=('BUY' if delta>0 else 'SELL'),abs(delta),'QUANT_STRATEGY'
    else:return {'state':'NO_ACTION','reason':'NO_ADJACENT_TARGET','source_type':None,'quantity':'0'}
    quantity=min(wanted,config.maximum_order_quantity)
    if side=='BUY':quantity=rounded(quantity,config.quantity_step,ROUND_FLOOR)
    if quantity<=0:return {'state':'NO_ACTION','reason':'TARGET_ALREADY_COVERED_OR_LOT_RESIDUAL','source_type':None,'quantity':'0'}
    return {'state':'ORDER','side':side,'quantity':str(quantity),'requested_quantity':str(wanted),
        'source_type':kind,'trigger_price':str(trigger) if trigger is not None else None,'trigger_reason':reason,
        'timing':'OPEN' if trigger is None or reason.endswith('GAP') else 'INTRABAR_UNORDERED'}
