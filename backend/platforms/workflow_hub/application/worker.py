"""Execute one fenced stage; unavailable capabilities stay explicitly waiting."""
from platforms.workflow_hub.domain.contracts import StageResult


class WorkflowWorker:
    def __init__(self, repository, handlers):
        self.repository, self.handlers = repository, dict(handlers)

    async def execute(self, grant):
        context = await self.repository.begin(grant)
        if context is None:
            return True
        context['_lease']={'dispatch_id':str(grant['dispatch_id']),'token':str(grant['lease_token'])}
        handler = self.handlers.get(context['stage'])
        result = await handler(context) if handler else StageResult(disposition='WAIT',reason='STAGE_NOT_IMPLEMENTED')
        await self.repository.complete(grant, StageResult.model_validate(result))
        return True
