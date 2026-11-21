"""All tests opt out of workstation credentials and services before app imports."""
import os
from pathlib import Path

def pytest_sessionstart(session):
    from scripts.runtime_isolation import deny_validation_endpoint
    for name in ('XUNTRADE_TEST_DATABASE_URL','XUNTRADE_TEST_KAFKA_BOOTSTRAP_SERVERS'):
        for target in os.getenv(name,'').split(','):deny_validation_endpoint(target)

os.environ.update({
    "XUNTRADE_STACK_PROFILE": "legacy", "EXECUTION_MODE": "disabled",
    "XUNTRADE_LOAD_LOCAL_CONFIG": "0",
    "CATALOG_BACKEND": "seeded", "WATCHLIST_BACKEND": "memory",
    "MARKET_CACHE_BACKEND": "memory", "MARKET_FACT_STORE": "disabled",
    "MARKET_INGESTION_BACKEND": "disabled", "AGENT_RUN_BACKEND": "memory",
    "AGENT_ANALYSIS_ENGINE": "deterministic", "TRADING_STATE_BACKEND": "memory",
    "MVP_RESEARCH_BACKEND": "memory", "STRATEGY_STATE_BACKEND": "memory",
    "USER_STRATEGY_EVALUATION_ENABLED": "1",
    "FACTOR_MINING_ENABLED": "0",
    "EVENT_PUBLISHING_ENABLED": "0", "CONSUMER_REPLAY_ENABLED": "0",
    "PAPER_STRATEGY_ROUTING_ENABLED": "0",
    "PAPER_MATCHING_GROUP_ID": "xuntradeagent-paper-matching-v1",
    "FLINK_NORMALIZER_GROUP_ID": "xuntrade-flink-normalize-bars-v2",
    "FLINK_REST_URL": "http://127.0.0.1:8082",
    "DATABASE_URL": "", "MIGRATION_DATABASE_URL": "", "MIGRATION_DATABASE_OWNER_ROLE": "",
    "AGENT_LLM_BASE_URL": "", "AGENT_LLM_API_KEY": "", "AGENT_LLM_MODEL": "",
    "AGENT_LLM_PROVIDERS_JSON": "[]", "AGENT_LLM_ACTIVE_PROVIDER": "",
    "AGENT_LLM_MAX_OUTPUT_TOKENS": "4096", "AGENT_LLM_THINKING_MODE": "provider_default",
    "ARTIFACT_STORE": "filesystem", "S3_ACCESS_KEY": "", "S3_SECRET_KEY": "",
    "ARTIFACT_LOCAL_DIR": str(Path(__file__).parent / "var/tests/artifacts"),
    "AGENT_AUDIT_DIR": str(Path(__file__).parent / "var/tests/audit"),
})
