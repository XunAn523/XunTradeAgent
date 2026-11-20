"""Versioned business dispatch catalogue, shared by producers, consumers and deployment."""
from dataclasses import dataclass

PRESERVED_EVENT_TOPICS=tuple('''market.raw.normalized.v1 market.bar.closed.v1 market.snapshot.created.v1 market.snapshot.retired.v1
factor.run.requested.v1 factor.run.completed.v1 factor.mining.completed.v1 factor.revision.published.v1 factor.revision.revoked.v1
market.raw.rejected.v1 strategy.revision.published.v1 strategy.signal.generated.v1 strategy.signal.created.v1 strategy.paper.signal.v1
backtest.run.requested.v1 backtest.run.completed.v1 trading.order.changed.v1'''.split())


@dataclass(frozen=True, slots=True)
class DispatchContract:
    kind: str
    topic: str
    component: str
    partition_identity: str
    max_bytes: int = 262144

    @property
    def retry_topic(self):
        return self.topic.removesuffix('.v1')+'.retry.v1'

    @property
    def dead_letter_topic(self):
        return self.topic.removesuffix('.v1')+'.dead.v1'


CONTRACTS = {
    item.kind: item for item in (
        DispatchContract('market-interactive', 'market.collect.interactive.v1', 'market-collector', 'tenant/provider/series'),
        DispatchContract('market-detail', 'market.collect.detail.v1', 'market-collector', 'tenant/provider/series'),
        DispatchContract('market-background', 'market.collect.background.v1', 'market-collector', 'tenant/provider/series'),
        DispatchContract('agent', 'agent.run.requested.v1', 'agent-analysis', 'tenant/run'),
        DispatchContract('mining', 'factor.mining.requested.v1', 'factor-mining', 'tenant/run'),
        DispatchContract('backtest', 'backtest.execute.requested.v1', 'versioned-backtest', 'tenant/run'),
        DispatchContract('replay', 'operations.replay.requested.v1', 'consumer-replay', 'tenant/replay'),
        DispatchContract('projection', 'analytics.projection.requested.v1', 'analytics-projection', 'tenant/aggregate'),
        DispatchContract('workflow', 'workflow.quant.execute.v1', 'quant-workflow', 'tenant/run'),
        DispatchContract('attribution', 'workflow.quant.attribution.v1', 'quant-workflow', 'tenant/run'),
        DispatchContract('model-proposal', 'factor.proposal.requested.v1', 'factor-proposal', 'tenant/run'),
        DispatchContract('workflow-wake', 'workflow.quant.dependency.v1', 'quant-workflow', 'tenant/run'),
        DispatchContract('pa-workflow', 'workflow.pa.execute.v1', 'pa-workflow', 'tenant/run'),
    )
}


def dispatch_topics():
    return tuple(topic for item in CONTRACTS.values() for topic in (item.topic, item.retry_topic, item.dead_letter_topic))
