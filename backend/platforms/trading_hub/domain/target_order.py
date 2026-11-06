"""Decimal target delta over actual inventory and every accepted residual."""
from dataclasses import dataclass
from decimal import Decimal,ROUND_FLOOR,localcontext

from platforms.trading_hub.domain.execution import Account,FeeProgress,number,rounded,affordable_buy,incremental_fees
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig


@dataclass(frozen=True)
class PendingOrder:
    side:str
    remaining:Decimal
    configuration:ExecutionConfig
    progress:FeeProgress=FeeProgress()
    limit_price:Decimal|None=None

    def __post_init__(self):
        if self.side not in {'BUY','SELL'} or number(self.remaining)<=0 or number(self.remaining)!=number(self.remaining).to_integral_value():
            raise ValueError('Pending residual requires positive whole shares and a side')
        if self.limit_price is not None and number(self.limit_price)<=0:
            raise ValueError('Pending limit price must be positive')
        if (self.configuration.market!='CN_MAIN_BOARD_DAILY' or self.configuration.contract_multiplier!=1
                or self.progress.side not in {'',self.side}
                or min(number(self.progress.notional),number(self.progress.commission),number(self.progress.tax))<0):
            raise ValueError('Pending residual requires a matching frozen cash-equity fee policy')


def target_order(signal,account:Account,pending:tuple[PendingOrder,...],price,configuration:ExecutionConfig):
    """Conservative funding estimate; fills still recheck actual cash/T+1/prices."""
    price=number(price)
    if price<=0 or rounded(price,configuration.price_tick)!=price or len(pending)>1000 or configuration.market!='CN_MAIN_BOARD_DAILY' or configuration.contract_multiplier!=1:
        raise ValueError('Unsupported target order scope or pending budget')
    with localcontext() as arithmetic:
        arithmetic.prec=128
        bought=sum((order.remaining for order in pending if order.side=='BUY'),Decimal(0))
        sold=sum((order.remaining for order in pending if order.side=='SELL'),Decimal(0))
        projected=account.quantity+bought-sold
        base={'side':None,'quantity':'0','actual_quantity':str(account.quantity),'projected_quantity':str(projected),
            'pending_buy':str(bought),'pending_sell':str(sold),'target_quantity':None,'available_cash':None}
        def no(reason):return {**base,'state':'NO_ACTION','reason':reason}
        if signal.get('state')!='SUCCEEDED':return no('SIGNAL_NOT_AVAILABLE')
        if signal.get('action') not in {'ENTER_LONG','EXIT_LONG'}:return no('NO_TARGET_CHANGE')
        exposure=number(signal.get('target_exposure'))
        if not 0<=exposure<=1:raise ValueError('Cash-equity exposure must be in [0,1]')
        if signal['action']=='EXIT_LONG' and exposure!=0:raise ValueError('EXIT_LONG must target zero')
        if sold>account.quantity or projected<0:return no('PENDING_POSITION_RECONCILIATION_REQUIRED')
        equity=account.cash+account.quantity*price
        if equity<=0:return no('NONPOSITIVE_EQUITY')
        target=rounded(equity*exposure/price,configuration.quantity_step,ROUND_FLOOR)
        base['target_quantity']=str(target)
        delta=target-projected
        if delta==0:return no('TARGET_ALREADY_COVERED')
        if (delta>0 and sold) or (delta<0 and bought):return no('CONFLICTING_PENDING_ORDERS')
        reserved=Decimal(0)
        for order in pending:
            if order.side!='BUY':continue
            config=order.configuration
            ceiling=price*(1+(config.price_limit_rate or Decimal(0)))*(1+config.slippage_bps/10000)
            estimate=min(ceiling,order.limit_price) if order.limit_price is not None else ceiling
            notional=rounded(order.remaining*estimate,config.cash_precision)
            fees,_=incremental_fees('BUY',notional,config,order.progress)
            reserved+=notional+fees
        cash=max(Decimal(0),account.cash-reserved)
        base['available_cash']=str(cash)
        if delta>0:
            estimate=rounded(price*(1+(configuration.price_limit_rate or Decimal(0)))*(1+configuration.slippage_bps/10000),configuration.price_tick)
            quantity=affordable_buy(cash,min(delta,configuration.maximum_order_quantity),estimate,configuration)
            side='BUY'
        else:
            desired=min(-delta,account.quantity-sold,configuration.maximum_order_quantity)
            # A full odd-lot exit is permitted; partial reductions remain lot aligned.
            quantity=desired if target==0 and desired==account.quantity-sold else rounded(desired,configuration.quantity_step,ROUND_FLOOR)
            side='SELL'
        if quantity<=0:return no('CASH_OR_LOT_RESIDUAL')
        return {**base,'state':'ORDER','reason':'TARGET_DELTA','side':side,'quantity':str(quantity)}
