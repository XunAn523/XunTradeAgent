"""Explicit infrastructure roles for the unified deployment; legacy fixtures stay isolated."""
from dataclasses import dataclass
import os
from urllib.parse import urlsplit


@dataclass(frozen=True, slots=True)
class StackSettings:
    profile: str
    execution_mode: str

    @property
    def unified(self):
        return self.profile == 'unified'

    @classmethod
    def from_environment(cls, values=None):
        values = os.environ if values is None else values
        profile = values.get('XUNTRADE_STACK_PROFILE', 'legacy').casefold()
        if profile not in {'legacy', 'unified'}:
            raise ValueError('XUNTRADE_STACK_PROFILE must be legacy or unified')
        mode = values.get('EXECUTION_MODE', 'disabled').casefold()
        if mode not in {'disabled', 'paper'}:
            raise ValueError('EXECUTION_MODE must be disabled or paper; live execution is unavailable')
        settings = cls(profile, mode)
        if not settings.unified:
            return settings
        required = {
            'CATALOG_BACKEND': 'postgres', 'WATCHLIST_BACKEND': 'postgres',
            'AGENT_RUN_BACKEND': 'postgres', 'MVP_RESEARCH_BACKEND': 'postgres',
            'STRATEGY_STATE_BACKEND': 'postgres', 'TRADING_STATE_BACKEND': 'postgres',
            'MARKET_CACHE_BACKEND': 'redis', 'MARKET_FACT_STORE': 'clickhouse',
            'MARKET_INGESTION_BACKEND': 'postgres', 'TASK_DISPATCH_BACKEND': 'kafka',
        }
        for name, expected in required.items():
            if values.get(name, '').casefold() != expected:
                raise ValueError('Unified stack requires '+name+'='+expected)
        if values.get('EVENT_PUBLISHING_ENABLED', '').casefold() not in {'1', 'true'}:
            raise ValueError('Unified stack requires EVENT_PUBLISHING_ENABLED=1')
        for name, schemes in {'DATABASE_URL': {'postgres', 'postgresql'},
                              'REDIS_URL': {'redis', 'rediss'},
                              'REDIS_COORDINATION_URL': {'redis', 'rediss'},
                              'CLICKHOUSE_URL': {'http', 'https'}}.items():
            try:
                parsed = urlsplit(values.get(name, ''))
                valid = parsed.scheme in schemes and bool(parsed.hostname) and bool(parsed.port or parsed.scheme in {'http', 'https', 'redis', 'rediss', 'postgres', 'postgresql'})
            except ValueError:
                valid = False
            if not valid:
                raise ValueError('Unified stack requires a valid '+name)
        if not values.get('KAFKA_BOOTSTRAP_SERVERS', '').strip():
            raise ValueError('Unified stack requires KAFKA_BOOTSTRAP_SERVERS')
        if values.get('PAPER_STRATEGY_ROUTING_ENABLED', '0').casefold() in {'1', 'true'} and mode != 'paper':
            raise ValueError('Paper routing requires EXECUTION_MODE=paper')
        return settings
