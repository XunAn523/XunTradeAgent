"""Validate deployment roles without opening a connection or displaying credentials."""
import json
from apps.market_gateway.config import MarketGatewaySettings
from platforms.shared.runtime.stack import StackSettings
from platforms.shared.kernel.dispatch import CONTRACTS


def main():
    MarketGatewaySettings.from_environment()
    settings=StackSettings.from_environment()
    print(json.dumps({'profile':settings.profile,'execution_mode':settings.execution_mode,
        'roles':{'messages':'kafka','business_state':'postgres','time_series':'clickhouse','cache':'redis'} if settings.unified else {'mode':'legacy'},
        'dispatch_contracts':[{name:getattr(item,name) for name in ('kind','topic','component','partition_identity','max_bytes','retry_topic','dead_letter_topic')} for item in CONTRACTS.values()]},indent=2))


if __name__=='__main__':main()
