"""PA Workflow B is opt-in and has no live execution mode."""
import json,os,re
from platforms.shared.runtime.stack import StackSettings

def enabled():
    value=os.getenv('WORKFLOW_B_ENABLED','0').casefold()
    if value not in {'0','1','true','false'}:raise ValueError('WORKFLOW_B_ENABLED must be a boolean')
    active=value in {'1','true'}
    stack=StackSettings.from_environment()
    if active and (not stack.unified or stack.execution_mode!='paper'):raise ValueError('PA Workflow B requires explicit unified Paper mode')
    return active

def model_metadata():
    value=json.loads(os.environ['WORKFLOW_B_MODEL_METADATA'])
    if set(value)!={'provider_id','configuration_hash','prompt_version','origin'}:raise ValueError('Invalid PA model metadata')
    if (value['origin'] not in {'LLM_API','DETERMINISTIC_FIXTURE'} or not isinstance(value['configuration_hash'],str)
            or not re.fullmatch('[0-9a-f]{64}',value['configuration_hash'])
            or any(not isinstance(value[k],str) or not 1<=len(value[k])<=80 for k in ('provider_id','prompt_version'))):raise ValueError('Invalid PA model identity')
    return value
