"""Explicit revision and input scope for immutable research replays."""
from decimal import Decimal
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig, BoundedDecimal


class BacktestRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    contract_version: Literal["versioned-backtest-v1"] = "versioned-backtest-v1"
    mode: Literal["FACTOR", "USER_STRATEGY"]
    resource_id: UUID
    revision: int = Field(ge=1, le=1000000, strict=True)
    snapshot_id: UUID
    scope: Literal["FACTOR_HOLDOUT_REPLAY", "EXPLORATORY"]
    execution: ExecutionConfig | None = None
    initial_position: BoundedDecimal = Field(default=Decimal(0), ge=0, le=1000000000)

    @model_validator(mode="after")
    def supported(self):
        if self.execution is not None and self.execution.market != "CN_MAIN_BOARD_DAILY":
            raise ValueError("the public backtest contract requires the supported CN daily model")
        if self.execution is not None and self.execution.order_policy!='day-orders-sized-to-participation-v1':
            raise ValueError('the public backtest contract requires the DAY replay policy')
        if self.scope == "FACTOR_HOLDOUT_REPLAY" and (self.mode != "FACTOR" or self.initial_position != 0):
            raise ValueError("holdout replay requires one frozen factor and a flat initial position")
        return self

    def identity(self):
        return canonical_hash(self.model_dump(mode="json"))
