"""Frozen simulation parameters shared by research, backtests and Paper."""
from decimal import Decimal
from typing import Literal, Annotated
import hashlib
import json

from pydantic import BaseModel, ConfigDict, Field, model_validator

BoundedDecimal = Annotated[Decimal, Field(max_digits=28, decimal_places=10, allow_inf_nan=False)]


class ExecutionConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    version: Literal["cash-equity-execution-v1"] = "cash-equity-execution-v1"
    market: Literal["CN_MAIN_BOARD_DAILY", "CONFIGURED_TEST"] = "CN_MAIN_BOARD_DAILY"
    cash_precision: BoundedDecimal = Field(default=Decimal("0.01"), gt=0, le=1)
    price_tick: BoundedDecimal = Field(default=Decimal("0.01"), gt=0, le=100)
    quantity_step: BoundedDecimal = Field(default=Decimal("100"), gt=0, le=1000000)
    maximum_order_quantity: BoundedDecimal = Field(default=Decimal("1000000"), gt=0, le=1000000)
    maximum_volume_participation: BoundedDecimal = Field(default=Decimal("0.05"), gt=0, le=1)
    contract_multiplier: BoundedDecimal = Field(default=Decimal("1"), gt=0, le=1000000)
    settlement_sessions: Literal[0, 1] = 1
    commission_rate: BoundedDecimal = Field(default=Decimal("0.0003"), ge=0, le=1)
    minimum_commission: BoundedDecimal = Field(default=Decimal("5"), ge=0, le=1000000)
    sell_tax_rate: BoundedDecimal = Field(default=Decimal("0.0005"), ge=0, le=1)
    slippage_bps: BoundedDecimal = Field(default=Decimal("5"), ge=0, le=1000)
    initial_cash: BoundedDecimal = Field(default=Decimal("1000000"), gt=0, le=Decimal("1e18"))
    price_limit_rate: BoundedDecimal | None = Field(default=Decimal("0.10"), gt=0, le=1)
    annual_trading_sessions: int = Field(default=252, ge=1, le=366, strict=True)
    session_minutes: int = Field(default=240, ge=1, le=1440, strict=True)
    fill_policy: Literal["next-session-open-v1"] = "next-session-open-v1"
    protection_policy: Literal["stop-first-no-same-bar-entry-exit-v1"] = "stop-first-no-same-bar-entry-exit-v1"
    fee_policy: Literal["cumulative-order-minimum-v1"] = "cumulative-order-minimum-v1"
    order_policy: Literal["day-orders-sized-to-participation-v1","paper-gtc-residual-v1"] = "day-orders-sized-to-participation-v1"

    @model_validator(mode="after")
    def supported_market(self):
        if self.market == "CN_MAIN_BOARD_DAILY" and (
                self.price_tick != Decimal("0.01") or self.quantity_step != 100
                or self.contract_multiplier != 1 or self.settlement_sessions != 1 or self.price_limit_rate != Decimal("0.10")
                or self.session_minutes != 240):
            raise ValueError("CN normal main-board model requires tick 0.01, buy lot 100, multiplier 1, T+1 and 10% price bands")
        return self


PAPER_STORAGE_BROKER_ID='paper_cash_equity_v1'
PAPER_ORDER_POLICY='paper-gtc-residual-v1'


def execution_hash(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()


def paper_execution_config(**overrides):
    return ExecutionConfig.model_validate({**ExecutionConfig().model_dump(mode='json'),**overrides,'order_policy':PAPER_ORDER_POLICY})
