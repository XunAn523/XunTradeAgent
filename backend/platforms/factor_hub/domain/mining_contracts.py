"""Versioned F1 mining requests, budgets and explicit revision publication."""
from __future__ import annotations

from enum import StrEnum
import hashlib
import json
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator, field_validator
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig


CONTRACT_VERSION = "factor-mining.v1"
ENGINE_ID = "template_search_v1"
RUNTIME_POLICY = 'owned-process-db-clock-admission-v3'
Window = Annotated[int, Field(strict=True, ge=2, le=250)]


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    @field_validator("*",mode="after")
    @classmethod
    def portable_strings(cls,value):
        def check(item):
            if isinstance(item,str):
                if '\0' in item or not item.strip():
                    raise ValueError("contract strings must be nonblank and contain no NUL")
                try:
                    item.encode('utf-8')
                except UnicodeEncodeError as exc:
                    raise ValueError("contract strings require valid UTF-8") from exc
            elif isinstance(item,dict):
                for key,child in item.items():
                    check(key)
                    check(child)
            elif isinstance(item,(list,tuple)):
                for child in item:
                    check(child)
        check(value)
        return value


class MiningState(StrEnum):
    PENDING = "PENDING"
    WAITING_FOR_DATA = "WAITING_FOR_DATA"
    RUNNING = "RUNNING"
    VALIDATING = "VALIDATING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    BUDGET_EXHAUSTED = "BUDGET_EXHAUSTED"


TERMINAL_STATES = frozenset({MiningState.SUCCEEDED, MiningState.FAILED, MiningState.CANCELLED, MiningState.BUDGET_EXHAUSTED})


class TemplateSpec(Contract):
    kind: Literal["MOMENTUM", "EMA_SPREAD", "MEAN_REVERSION", "VOLATILITY", "PRICE_VOLUME"]
    parameters: dict[str, tuple[Window, ...]]

    @model_validator(mode="after")
    def supported_parameters(self):
        required = {"fast", "slow"} if self.kind == "EMA_SPREAD" else {"window"}
        if set(self.parameters) != required or any(not 1 <= len(values) <= 16 for values in self.parameters.values()):
            raise ValueError(f"{self.kind} requires {sorted(required)} with 1 to 16 window values")
        return self


def default_templates() -> tuple[TemplateSpec, ...]:
    return (
        TemplateSpec(kind="MOMENTUM", parameters={"window": (2, 3, 5, 10, 20)}),
        TemplateSpec(kind="EMA_SPREAD", parameters={"fast": (3, 6), "slow": (10, 20)}),
        *(TemplateSpec(kind=kind, parameters={"window": (5, 10, 20)}) for kind in ("MEAN_REVERSION", "VOLATILITY", "PRICE_VOLUME")),
    )


class SearchBudget(Contract):
    max_attempts: int = Field(default=64, ge=1, le=256, strict=True)
    max_nodes: int = Field(default=32, ge=1, le=64, strict=True)
    max_seconds: float = Field(default=30, ge=0.01, le=300, allow_inf_nan=False)
    max_memory_mb: int = Field(default=512, ge=128, le=2048, strict=True)
    concurrency: Literal[1] = 1
    worker_retry_limit: int = Field(default=3, ge=1, le=10, strict=True)
    data_wait_seconds: int = Field(default=300, ge=1, le=3600, strict=True)
    watchdog_grace_seconds: float = Field(default=0.25, ge=0.05, le=1, allow_inf_nan=False)


class SplitProtocol(Contract):
    version: Literal["f1-input-v1"] = "f1-input-v1"
    warmup: int = Field(default=30, ge=2, le=5000, strict=True)
    horizon: int = Field(default=1, ge=1, le=1000, strict=True)
    gap: int = Field(default=0, ge=0, le=1000, strict=True)
    train_fraction: float = Field(default=0.6, gt=0, lt=1, allow_inf_nan=False)
    validation_fraction: float = Field(default=0.2, gt=0, lt=1, allow_inf_nan=False)
    minimum_train: int = Field(default=120, ge=4, strict=True)
    minimum_validation: int = Field(default=40, ge=4, strict=True)
    minimum_holdout: int = Field(default=40, ge=4, strict=True)
    minimum_coverage: float = Field(default=0.9, gt=0, le=1, allow_inf_nan=False)

    @model_validator(mode="after")
    def leave_holdout(self):
        if self.train_fraction + self.validation_fraction >= 1:
            raise ValueError("partition fractions must leave a final holdout")
        return self


class ValidationProtocol(Contract):
    version: Literal["f1-validation-v1"] = "f1-validation-v1"
    evaluation_scope: Literal["FORMAL_RESEARCH", "TECHNICAL_TEST"] = "FORMAL_RESEARCH"
    minimum_abs_validation_ic: float = Field(default=0.02, ge=0, le=1, allow_inf_nan=False)
    minimum_holdout_ic: float = Field(default=0, ge=-1, le=1, allow_inf_nan=False)
    minimum_net_return: float = Field(default=0, ge=-1, le=10, allow_inf_nan=False)
    maximum_turnover: float = Field(default=100, gt=0, le=10000, allow_inf_nan=False)
    minimum_cost_trades: int = Field(default=1, ge=1, le=100000, strict=True)
    minimum_positive_validation_folds: int = Field(default=2, ge=0, le=2, strict=True)
    duplicate_abs_correlation: float = Field(default=0.98, gt=0, le=1, allow_inf_nan=False)
    minimum_duplicate_pairs: int = Field(default=20, ge=4, strict=True)
    mapping: Literal["train-zscore-tanh-v1"] = "train-zscore-tanh-v1"
    maximum_exposure: float = Field(default=1, gt=0, le=1, allow_inf_nan=False)
    allow_short: Literal[False] = False


class MiningSource(Contract):
    provider_id: str = Field(min_length=1, max_length=80)
    instrument_id: str = Field(min_length=1, max_length=160)
    timeframe: Literal["1d"] = "1d"
    max_bars: int = Field(default=500, ge=40, le=10000, strict=True)


class AlphaSearch(Contract):
    steps: int = Field(default=2,ge=1,le=16,strict=True)
    batch_size: int = Field(default=8,ge=4,le=16,strict=True)
    formula_length: int = Field(default=6,ge=4,le=8,strict=True)


class FixedFactor(Contract):
    factor_id: UUID
    revision: int = Field(ge=1,strict=True)


class CombinationSearch(Contract):
    factors: tuple[FixedFactor,...] = Field(min_length=2,max_length=8)
    weight_grid: tuple[tuple[Annotated[float,Field(strict=True,allow_inf_nan=False)],...],...] = Field(min_length=1,max_length=64)

    @model_validator(mode='after')
    def fixed_grid(self):
        import math
        if len({str(r.factor_id) for r in self.factors})!=len(self.factors):
            raise ValueError('combination requires different fixed factor identities')
        if any(len(w)!=len(self.factors) or any(not math.isfinite(x) for x in w)
               or not 0<math.fsum(abs(x) for x in w)<=1+1e-12 for w in self.weight_grid):
            raise ValueError('weight rows require finite nonzero L1 norm <= 1 and one weight per factor')
        return self


class SearchConfiguration(Contract):
    contract_version: Literal["factor-mining.v1"] = CONTRACT_VERSION
    mode: Literal["TIMESERIES_SINGLE"] = "TIMESERIES_SINGLE"
    engine_id: Literal["template_search_v1","alpha_master_rl_qualified_v1","factor_combination_v1"] = ENGINE_ID
    alpha: AlphaSearch | None = None
    combination: CombinationSearch | None = None
    seed: int = Field(default=0, ge=0, le=2**32-1, strict=True)
    templates: tuple[TemplateSpec, ...] = Field(default_factory=default_templates, min_length=1, max_length=16)
    split: SplitProtocol = Field(default_factory=SplitProtocol)
    validation: ValidationProtocol = Field(default_factory=ValidationProtocol)
    budget: SearchBudget = Field(default_factory=SearchBudget)
    execution: ExecutionConfig = Field(default_factory=ExecutionConfig)

    @model_validator(mode="after")
    def valid_configuration(self):
        if self.engine_id=='alpha_master_rl_qualified_v1':
            if self.alpha is None or self.combination is not None or self.alpha.steps*self.alpha.batch_size>self.budget.max_attempts:
                raise ValueError('qualified AlphaMaster needs explicit settings inside the shared trial budget')
        elif self.engine_id=='factor_combination_v1':
            if self.combination is None or self.alpha is not None or len(self.combination.weight_grid)>self.budget.max_attempts:
                raise ValueError('factor combination needs fixed revisions and a grid inside the shared trial budget')
        elif self.alpha is not None or self.combination is not None:
            raise ValueError('engine-specific settings cannot be applied to the template engine')
        if self.execution.order_policy!='day-orders-sized-to-participation-v1':
            raise ValueError('factor evaluation requires the DAY replay policy')
        required = max(max(values) + (1 if template.kind in {"MOMENTUM", "VOLATILITY", "PRICE_VOLUME"} else 0)
                       for template in self.templates for values in template.parameters.values()) if self.engine_id==ENGINE_ID else 2
        if self.split.warmup < required:
            raise ValueError(f"split warmup must be at least {required} for the selected templates")
        if self.validation.evaluation_scope == "FORMAL_RESEARCH" and (
                self.split.minimum_train < 120 or self.split.minimum_validation < 40 or self.split.minimum_holdout < 40):
            raise ValueError("formal research requires at least 120/40/40 effective samples")
        if self.validation.evaluation_scope == "FORMAL_RESEARCH" and self.execution.market != "CN_MAIN_BOARD_DAILY":
            raise ValueError("formal F1 research currently requires the supported CN daily market model")
        return self

    def canonical(self) -> dict:
        # Preserve every pre-extension template request hash and stored receipt.
        return self.model_dump(mode="json",exclude={name for name in ('alpha','combination') if getattr(self,name) is None})

    def request_hash(self) -> str:
        return canonical_hash(self.canonical())


class MiningRequest(SearchConfiguration):
    snapshot_id: UUID | None = None
    source: MiningSource | None = None
    research_series_id: str = Field(min_length=1, max_length=120)

    @model_validator(mode="after")
    def one_input(self):
        if (self.snapshot_id is None) == (self.source is None):
            raise ValueError("specify exactly one snapshot_id or source")
        return self

    def search_configuration(self) -> SearchConfiguration:
        payload=self.canonical()
        return SearchConfiguration.model_validate({key:payload[key] for key in SearchConfiguration.model_fields if key in payload})


class PublishRevision(Contract):
    contract_version: Literal["factor-mining.v1"] = CONTRACT_VERSION
    factor_id: UUID
    revision: int = Field(ge=1, strict=True)
    validation_report_id: UUID
    channel: Literal["RESEARCH"] = "RESEARCH"


class MiningPage(Contract):
    offset: int = Field(default=0, ge=0, le=100000, strict=True)
    limit: int = Field(default=20, ge=1, le=100, strict=True)


def canonical_hash(value: dict | list) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
