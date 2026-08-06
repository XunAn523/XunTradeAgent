"""Stable application errors exposed through API and gRPC adapters."""

from __future__ import annotations


class DataHubError(Exception):
    """Base error carrying a stable, client-safe code."""

    code = "DATA_HUB_ERROR"
    status_code = 400

    def __init__(self, message: str, *, details: dict[str, object] | None = None) -> None:
        super().__init__(message)
        self.details = details or {}


class ProviderNotEnabledError(DataHubError):
    code = "PROVIDER_NOT_ENABLED"
    status_code = 404


class UnknownInstrumentMappingError(DataHubError):
    code = "UNKNOWN_INSTRUMENT_MAPPING"
    status_code = 404


class WatchlistGroupNotFoundError(DataHubError):
    code = "WATCHLIST_GROUP_NOT_FOUND"
    status_code = 404


class WatchlistGroupNameConflictError(DataHubError):
    code = "WATCHLIST_GROUP_NAME_CONFLICT"
    status_code = 409


class WatchlistGroupMarketScopeMismatchError(DataHubError):
    code = "WATCHLIST_GROUP_MARKET_SCOPE_MISMATCH"
    status_code = 422


class TimeframeNotSupportedError(DataHubError):
    code = "TIMEFRAME_NOT_SUPPORTED"
    status_code = 422


class MarketDataKindNotSupportedError(DataHubError):
    code = "MARKET_DATA_KIND_NOT_SUPPORTED"
    status_code = 422


class HistoryRangeNotAvailableError(DataHubError):
    code = "HISTORY_RANGE_NOT_AVAILABLE"
    status_code = 422


class UpstreamRateLimitedError(DataHubError):
    code = "UPSTREAM_RATE_LIMITED"
    status_code = 429


class UpstreamSchemaInvalidError(DataHubError):
    code = "UPSTREAM_SCHEMA_INVALID"
    status_code = 502


class ProviderUnavailableError(DataHubError):
    code = "PROVIDER_UNAVAILABLE"
    status_code = 503


class CacheMissError(DataHubError):
    code = "CACHE_MISS"
    status_code = 404


class RefreshNotAllowedError(DataHubError):
    code = "REFRESH_NOT_ALLOWED"
    status_code = 403


class InvalidMarketDataError(DataHubError):
    code = "INVALID_MARKET_DATA"
    status_code = 422


class AgentRunNotFoundError(DataHubError):
    code = "RUN_NOT_FOUND"
    status_code = 404


class AgentRunStateConflictError(DataHubError):
    code = "RUN_STATE_CONFLICT"
    status_code = 409


class AgentSnapshotNotFoundError(DataHubError):
    code = "SNAPSHOT_NOT_FOUND"
    status_code = 404


class AgentSnapshotHashMismatchError(DataHubError):
    code = "SNAPSHOT_HASH_MISMATCH"
    status_code = 409


class AgentSnapshotProviderNotAllowedError(DataHubError):
    code = "SNAPSHOT_PROVIDER_NOT_ALLOWED"
    status_code = 422


class AgentSnapshotNotClosedError(DataHubError):
    code = "SNAPSHOT_NOT_CLOSED"
    status_code = 422


class AgentSourceCapabilityError(DataHubError):
    code = "ANALYSIS_SOURCE_CAPABILITY_MISMATCH"
    status_code = 422


class AgentTradeSignalInvalidError(DataHubError):
    code = "TRADE_SIGNAL_INVALID"
    status_code = 422


class AgentModelUnavailableError(DataHubError):
    code = "AGENT_MODEL_UNAVAILABLE"
    status_code = 503


class AgentModelProviderNotFoundError(DataHubError):
    code = "AGENT_MODEL_PROVIDER_NOT_FOUND"
    status_code = 422


class AgentModelProviderNotConfiguredError(DataHubError):
    code = "AGENT_MODEL_PROVIDER_NOT_CONFIGURED"
    status_code = 503


class TradingOrderValidationError(DataHubError):
    code = "TRADING_ORDER_INVALID"
    status_code = 422


class TradingBrokerNotAvailableError(DataHubError):
    code = "TRADING_BROKER_NOT_AVAILABLE"
    status_code = 422
