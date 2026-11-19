import os

from platforms.shared.runtime.database import resolve_database_url
from platforms.shared.runtime.stack import StackSettings
from platforms.workflow_hub.adapters.repository import WorkflowRepository


def enabled():
    value = os.getenv('WORKFLOW_A_ENABLED','0').casefold()
    if value not in {'0','1','false','true'}:
        raise ValueError('WORKFLOW_A_ENABLED must be a boolean')
    active = value in {'1','true'}
    if active and not StackSettings.from_environment().unified:
        raise ValueError('Workflow A requires the unified PG/Kafka stack')
    return active


def build_workflow_repository():
    return WorkflowRepository(resolve_database_url()) if enabled() else None


def model_enabled():
    value=os.getenv('WORKFLOW_LLM_ENABLED','0').casefold()
    if value not in {'0','1','false','true'}:
        raise ValueError('WORKFLOW_LLM_ENABLED must be a boolean')
    active=value in {'1','true'}
    if active and not enabled():raise ValueError('Model proposals require Workflow A')
    return active


def paper_enabled():
    value=os.getenv('WORKFLOW_PAPER_ENABLED','0').casefold()
    if value not in {'0','1','false','true'}:raise ValueError('WORKFLOW_PAPER_ENABLED must be a boolean')
    active=value in {'1','true'}
    if active and (not enabled() or StackSettings.from_environment().execution_mode!='paper'):
        raise ValueError('Workflow Paper requires Workflow A and explicit unified paper mode')
    return active
