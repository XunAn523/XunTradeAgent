"""One Kafka collection entry point; workflow requests use the exact range path."""


class MarketCollectionHandler:
    def __init__(self,collector,ranges,*,workflow_enabled):
        self.collector,self.ranges,self.workflow_enabled=collector,ranges,workflow_enabled

    async def execute(self,grant):
        if grant['payload'].get('kind')=='workflow-range':
            if not self.workflow_enabled:
                await self.ranges.repository.status(grant,'WAITING_METADATA','WORKFLOW_A_DISABLED')
                return True
            return await self.ranges.execute(grant)
        await self.collector.perform_payload(grant['payload'])
        return True
