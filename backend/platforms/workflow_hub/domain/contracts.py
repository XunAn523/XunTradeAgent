"""Workflow requests describe intent; they never confer data or execution rights."""
from enum import StrEnum
from typing import Literal
from uuid import UUID

from pydantic import Field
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


class WorkflowRequest(Contract):
    contract_version: Literal['quant-workflow-v1'] = 'quant-workflow-v1'
    source: Literal['QUANT_STRATEGY'] = 'QUANT_STRATEGY'
    mode: Literal['research', 'synthetic_paper'] = 'research'
    instrument_id: str = Field(min_length=5, max_length=160, pattern=r'^EQUITY:CN\.SSE:[0-9]{6}$')
    timeframe: Literal['1d'] = '1d'
    snapshot_id: UUID | None = None
    budget: WorkflowBudget = Field(default_factory=WorkflowBudget)

    def identity(self):
        return canonical_hash(self.model_dump(mode='json'))


class StageResult(Contract):
    disposition: Literal['ADVANCE', 'WAIT', 'NO_QUALIFIED_CANDIDATE', 'OBSERVE']
    reason: str = Field(min_length=1, max_length=120, pattern=r'^[A-Z][A-Z0-9_]*$')
    references: dict[str, str] = Field(default_factory=dict, max_length=32)


def successor(stage, mode):
    stages = list(Stage)
    stage = Stage(stage)
    if stage == Stage.INDEPENDENT_VALIDATION and mode == 'research':
        return None
    index = stages.index(stage)
    return stages[index+1] if index+1 < len(stages) else None
