"""Cumulative PA entry admission at the executable price; never a loss guarantee."""
from decimal import Decimal,ROUND_FLOOR,localcontext
from platforms.trading_hub.domain.execution import FeeProgress,incremental_fees,number,rounded

HARD_NOTIONAL=Decimal('100000')
HARD_STOP_RISK=Decimal('2000')

def entry_risk(*,quantity,filled_quantity,price,stop,progress,config,maximum_notional,maximum_loss):
    """Reject the remaining order if its full execution would exceed authority.

    Existing fills keep their actual notional/fees; only the unfilled quantity is
    priced at this bar's executable (already slipped/rounded) entry price. The
    stop estimate includes the frozen exit slippage and liquidation fees.
    """
    with localcontext() as arithmetic:
        arithmetic.prec=128
        total,filled,entry,anchor=map(number,(quantity,filled_quantity,price,stop))
        maximum_notional=min(HARD_NOTIONAL,number(maximum_notional));maximum_loss=min(HARD_STOP_RISK,number(maximum_loss))
        if not 0<=filled<total or min(entry,anchor,maximum_notional,maximum_loss)<=0:raise ValueError('PA_FILL_RISK_INPUT_INVALID')
        if progress.side not in {'','BUY'} or min(progress.notional,progress.commission,progress.tax)<0:raise ValueError('PA_FILL_RISK_PROGRESS_INVALID')
        remaining=total-filled
        new_notional=rounded(remaining*entry*config.contract_multiplier,config.cash_precision)
        additional_buy_fee,_=incremental_fees('BUY',new_notional,config,progress)
        entry_notional=progress.notional+new_notional
        stop_price=rounded(anchor*(1-config.slippage_bps/10000),config.price_tick,ROUND_FLOOR)
        reason=None
        if anchor>=entry or stop_price<=0:reason='PA_FILL_STOP_PRICE_INVALID'
        stop_notional=rounded(total*max(stop_price,Decimal(0))*config.contract_multiplier,config.cash_precision)
        exit_fee=incremental_fees('SELL',stop_notional,config,FeeProgress())[0] if stop_notional>0 else Decimal(0)
        total_fees=progress.commission+progress.tax+additional_buy_fee+exit_fee
        stop_risk=max(Decimal(0),entry_notional-stop_notional)+total_fees
        if reason is None and entry_notional>maximum_notional:reason='PA_FILL_NOTIONAL_LIMIT'
        if reason is None and stop_risk>maximum_loss:reason='PA_FILL_STOP_RISK_LIMIT'
        return {'version':'pa-fill-risk-v1','allowed':reason is None,'reason':reason,'basis':'FULL_APPROVED_QUANTITY_CUMULATIVE',
            'approved_quantity':str(total),'filled_quantity':str(filled),'remaining_quantity':str(remaining),
            'executable_price':str(entry),'paid_notional':str(progress.notional),'projected_entry_notional':str(entry_notional),
            'stop_anchor':str(anchor),'estimated_stop_price':str(stop_price),'projected_total_fees':str(total_fees),
            'estimated_stop_risk':str(stop_risk),'maximum_notional':str(maximum_notional),'maximum_loss':str(maximum_loss),
            'gap_loss_guaranteed':False}
