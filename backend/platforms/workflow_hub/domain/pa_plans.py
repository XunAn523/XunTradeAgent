"""Paper PA plans are fixed decisions, never broker commands or credentials."""
from datetime import datetime
from decimal import Decimal
from typing import Annotated,Literal
from uuid import UUID
from pydantic import AwareDatetime,Field,model_validator
from platforms.factor_hub.domain.mining_contracts import Contract,canonical_hash

Price=Annotated[Decimal,Field(gt=0,max_digits=24,decimal_places=8,allow_inf_nan=False)]
Hash=Annotated[str,Field(pattern=r'^[0-9a-f]{64}$')]


class PAPlan(Contract):
    version:Literal['pa-paper-plan-v1']='pa-paper-plan-v1'
    environment:Literal['PAPER']='PAPER'
    source:Literal['PA_AGENT']='PA_AGENT'
    account_id:UUID
    instrument_id:str=Field(pattern=r'^EQUITY:CN\.SSE:(600|601|603|605)[0-9]{3}$')
    snapshot_id:UUID
    snapshot_hash:Hash
    account_context_hash:Hash
    action:Literal['NO_TRADE','ENTER_LONG','REDUCE_LONG','EXIT_LONG','CANCEL_ORDER']
    quantity:Decimal=Field(ge=0,le=1000000,max_digits=16,decimal_places=0,allow_inf_nan=False)
    order_type:Literal['MARKET','LIMIT']='MARKET'
    reference_price:Price
    limit_price:Price|None=None
    stop_loss_price:Price|None=None
    take_profit_price:Price|None=None
    cancel_order_id:UUID|None=None
    valid_until:AwareDatetime

    @model_validator(mode='after')
    def semantics(self):
        prices=(self.limit_price,self.stop_loss_price,self.take_profit_price)
        if any(value is not None and value%Decimal('.01') for value in prices):raise ValueError('PA_PRICE_TICK_REQUIRED')
        if self.action in {'NO_TRADE','CANCEL_ORDER'}:
            if self.quantity or any(value is not None for value in prices):raise ValueError('PA_NON_ORDER_ACTION_HAS_ORDER_FIELDS')
            if (self.action=='CANCEL_ORDER')!=(self.cancel_order_id is not None):raise ValueError('PA_CANCEL_REFERENCE_REQUIRED')
        else:
            if self.quantity<=0 or self.cancel_order_id is not None:raise ValueError('PA_ORDER_QUANTITY_REQUIRED')
            if self.order_type=='LIMIT' and self.limit_price is None:raise ValueError('PA_LIMIT_PRICE_REQUIRED')
            if self.order_type=='MARKET' and self.limit_price is not None:raise ValueError('PA_MARKET_LIMIT_CONFLICT')
            if self.action=='ENTER_LONG':
                entry=self.limit_price or self.reference_price
                if self.quantity%100 or self.stop_loss_price is None or self.stop_loss_price>=min(entry,self.reference_price):raise ValueError('PA_LONG_PROTECTION_AND_LOT_REQUIRED')
                if self.take_profit_price is not None and self.take_profit_price<=max(entry,self.reference_price):raise ValueError('PA_LONG_TARGET_DIRECTION')
            elif self.stop_loss_price is not None or self.take_profit_price is not None:raise ValueError('PA_EXIT_CANNOT_OPEN_SHORT_PROTECTION')
        return self

    def identity(self):return canonical_hash(self.model_dump(mode='json'))


class PAAutoPolicy(Contract):
    version:Literal['pa-paper-auto-policy-v1']='pa-paper-auto-policy-v1'
    account_id:UUID
    instrument_id:str=Field(pattern=r'^EQUITY:CN\.SSE:(600|601|603|605)[0-9]{3}$')
    model_configuration_hash:Hash
    prompt_version:str=Field(min_length=1,max_length=80)
    actions:tuple[Literal['ENTER_LONG','REDUCE_LONG','EXIT_LONG','CANCEL_ORDER'],...]=Field(min_length=1,max_length=4)
    maximum_notional:Price=Decimal('100000')
    maximum_loss:Price=Decimal('2000')
    maximum_plans:int=Field(ge=1,le=8,default=1,strict=True)
    valid_until:AwareDatetime


def check_plan(plan:PAPlan,context:dict,now:datetime,*,maximum_notional=Decimal('100000'),maximum_loss=Decimal('2000')):
    if now.tzinfo is None or plan.valid_until<=now:raise ValueError('PA_PLAN_EXPIRED')
    if (str(plan.account_id)!=context['account_id'] or plan.instrument_id!=context['instrument_id']
            or plan.account_context_hash!=canonical_hash(context)):raise ValueError('PA_ACCOUNT_CONTEXT_DIFFERS')
    position=Decimal(str(context['quantity']));pending=context['pending_orders']
    if plan.action=='NO_TRADE':return
    if plan.action=='CANCEL_ORDER':
        if str(plan.cancel_order_id) not in {item['order_id'] for item in pending}:raise ValueError('PA_CANCEL_ORDER_NOT_OWNED')
        return
    if pending:raise ValueError('PA_PENDING_ORDER_REQUIRES_RECONCILIATION')
    if plan.action=='ENTER_LONG':
        if position:raise ValueError('PA_ALREADY_HAS_POSITION')
        entry=plan.limit_price or plan.reference_price
        if plan.quantity*entry>maximum_notional or plan.quantity*(entry-plan.stop_loss_price)>maximum_loss:raise ValueError('PA_RISK_LIMIT')
        # Execution rechecks actual costs and current buying power under the account lock.
        if plan.quantity*entry>=Decimal(str(context['available_cash'])):raise ValueError('PA_CASH_LIMIT')
    else:
        if position<=0 or plan.quantity>position:raise ValueError('PA_EXIT_EXCEEDS_POSITION')
        if plan.action=='EXIT_LONG' and plan.quantity!=position:raise ValueError('PA_EXIT_REQUIRES_FULL_POSITION')
        if plan.action=='REDUCE_LONG' and plan.quantity>=position:raise ValueError('PA_REDUCE_REQUIRES_PARTIAL_POSITION')
