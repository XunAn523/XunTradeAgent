"""Workflow requests describe intent; they never confer data or execution rights."""
from enum import StrEnum
from typing import Literal
from uuid import UUID

from pydantic import Field, AwareDatetime, model_validator
from platforms.factor_hub.domain.mining_contracts import Contract, canonical_hash


class Stage(StrEnum):
    DATA_CHECK = 'DATA_CHECK'
    RESEARCH_DESIGN = 'RESEARCH_DESIGN'
    FACTOR_SEARCH = 'FACTOR_SEARCH'
    COMBINATION = 'COMBINATION'
    ASSEMBLY_BACKTEST = 'ASSEMBLY_BACKTEST'
    ATTRIBUTION = 'ATTRIBUTION'
    INDEPENDENT_VALIDATION = 'INDEPENDENT_VALIDATION'
    PAPER_ADMISSION = 'PAPER_ADMISSION'
    PAPER_RUNNING = 'PAPER_RUNNING'
    RECONCILIATION = 'RECONCILIATION'


class WorkflowBudget(Contract):
    max_stage_attempts: int = Field(default=64, ge=1, le=256, strict=True)
    max_generations: int = Field(default=3, ge=1, le=10, strict=True)


class DataRequirement(Contract):
    provider_id: Literal['eastmoney_public','sina_public','tencent_us_public','parquet_replay']
    min_bars: int = Field(default=300,ge=200,le=10000,strict=True)
    max_bars: int = Field(default=1000,ge=200,le=10000,strict=True)
    start_at: AwareDatetime | None = None
    end_at: AwareDatetime | None = None

    @model_validator(mode='after')
    def bounds(self):
        if self.min_bars>self.max_bars or (self.start_at and self.end_at and self.start_at>=self.end_at):
            raise ValueError('Data requirement range is invalid')
        return self


class WorkflowRequest(Contract):
    contract_version: Literal['quant-workflow-v1'] = 'quant-workflow-v1'
    source: Literal['QUANT_STRATEGY'] = 'QUANT_STRATEGY'
    mode: Literal['research', 'synthetic_paper'] = 'research'
    instrument_id: str = Field(min_length=5, max_length=160, pattern=r'^EQUITY:CN\.SSE:[0-9]{6}$')
    timeframe: Literal['1d'] = '1d'
    snapshot_id: UUID | None = None
    data_requirement: DataRequirement | None = None
    budget: WorkflowBudget = Field(default_factory=WorkflowBudget)

    def identity(self):
        # Keep A01 stored request identities unchanged when the new input is absent.
        return canonical_hash(self.model_dump(mode='json',exclude={'data_requirement'} if self.data_requirement is None else set()))

    @model_validator(mode='after')
    def one_data_input(self):
        if self.snapshot_id is not None and self.data_requirement is not None:
            raise ValueError('Choose one snapshot or one source requirement')
        return self


class StageResult(Contract):
    disposition: Literal['ADVANCE', 'WAIT', 'NO_QUALIFIED_CANDIDATE', 'OBSERVE','REFINE_FACTORS','REFINE_COMBINATION']
    reason: str = Field(min_length=1, max_length=120, pattern=r'^[A-Z][A-Z0-9_]*$')
    references: dict[str, str] = Field(default_factory=dict, max_length=32)


def successor(stage, mode):
    stages = list(Stage)
    stage = Stage(stage)
    if stage == Stage.INDEPENDENT_VALIDATION and mode == 'research':
        return None
    index = stages.index(stage)
    return stages[index+1] if index+1 < len(stages) else None
