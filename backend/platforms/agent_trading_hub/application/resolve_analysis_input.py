from __future__ import annotations

import hashlib
import json
import uuid
from platforms.shared.adapters.cache import RedisJsonCache
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from platforms.agent_trading_hub.domain.models import (
    AnalysisMode,
    AnalysisSnapshot,
    AnalysisSourceProfile,
    Replayability,
    RunMode,
)
from platforms.data_hub.application.query_bars import MarketQueryService
from platforms.data_hub.application.data_policy import authorize_source
from platforms.data_hub.domain.data_use import DataUse
from platforms.data_hub.domain.canonical_market_bar import BarSource, CanonicalMarketBar
from platforms.data_hub.domain.market_query import Adjustment, BarQuery, CachePolicy
from platforms.data_hub.domain.quality import QualityStatus
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.shared.kernel.errors import (
    AgentSnapshotNotClosedError,
    AgentSnapshotProviderNotAllowedError,
    AgentSourceCapabilityError,
)


# Agent research accepts a materially wider historical context than a single
# chart viewport.  Keep this bounded so a public provider or an LLM prompt
# cannot be expanded without an explicit product-level capacity decision.
MAX_AGENT_SNAPSHOT_BAR_LIMIT = 5_000
BUILTIN_REPLAY_INSTRUMENT='EQUITY:CN.SSE:600519'
BUILTIN_REPLAY_VERSION='builtin-cn-equity-v1'


@dataclass(frozen=True, slots=True)
class AnalysisInputRequest:
    provider_id: str
    instrument_id: str
    timeframe: CanonicalTimeframe
    bar_limit: int
    include_forming_context: bool = True
    refresh: bool = False


class AnalysisInputGateway:
    """Provider-agnostic Agent input boundary over canonical data-hub results.

    The gateway never imports a Provider HTTP client, private symbol mapping, cache,
    or raw payload.  `eastmoney_public` remains entirely behind MarketQueryService.
    `parquet_replay` is a deterministic local fixture until an external Parquet
    reader is configured; both return the same AnalysisSnapshot contract.
    """

    _profiles = {
        "eastmoney_public": AnalysisSourceProfile(
            provider_id="eastmoney_public",
            profile="LIVE_OBSERVATION",
            analysis_mode=AnalysisMode.LIVE_OBSERVATION,
            replayability=Replayability.EPHEMERAL,
            allowed_run_modes=frozenset({RunMode.RESEARCH}),
            allow_forming_context=True,
            allow_factor_signal=False,
            allow_order_intent=False,
        ),
        "parquet_replay": AnalysisSourceProfile(
            provider_id="parquet_replay",
            profile="REPLAY_DECISION",
            analysis_mode=AnalysisMode.REPLAY_DECISION,
            replayability=Replayability.REPLAYABLE,
            allowed_run_modes=frozenset({RunMode.RESEARCH, RunMode.PAPER}),
            allow_forming_context=False,
            allow_factor_signal=True,
            allow_order_intent=True,
        ),
    }

    def __init__(self, market_query: MarketQueryService, *, database_url: str = "") -> None:
        self._market_query = market_query
        self._database_url = database_url
        self._snapshots: dict[str, AnalysisSnapshot] = {}
        self._snapshot_cache = RedisJsonCache.configured('agent-input')

    def profiles(self) -> tuple[AnalysisSourceProfile, ...]:
        return tuple(self._profiles.values())

    @staticmethod
    def replay_catalog() -> dict:
        """Only the actual registered Agent fixture, never a fake market provider."""
        return {'provider_id':'parquet_replay','data_kind':'SYNTHETIC_FIXTURE','fixture_version':BUILTIN_REPLAY_VERSION,
            'instruments':[{'instrument_id':BUILTIN_REPLAY_INSTRUMENT,'asset_class':'EQUITY','venue_id':'CN.SSE',
                'symbol':'600519','display_name':'贵州茅台 · 内置模拟行情','quote_currency':'CNY','volume_unit':'SHARE',
                'native_timeframes':[value.value for value in CanonicalTimeframe],'derived_timeframes':[]}]}

    def get_profile(self, provider_id: str) -> AnalysisSourceProfile:
        profile = self._profiles.get(provider_id)
        if profile is None:
            raise AgentSnapshotProviderNotAllowedError(
                f"Provider '{provider_id}' has no enabled Agent source profile"
            )
        return profile

    async def authorize(self, provider_id: str, asset_class: str, use: DataUse) -> None:
        await authorize_source(self._database_url, provider_id, asset_class, use)

    async def resolve(self, request: AnalysisInputRequest) -> AnalysisSnapshot:
        await self.authorize(request.provider_id, request.instrument_id.split(":", 1)[0], DataUse.OBSERVE)
        profile = self.get_profile(request.provider_id)
        if request.provider_id == "eastmoney_public":
            snapshot = await self._resolve_eastmoney(profile, request)
        elif request.provider_id == "parquet_replay":
            snapshot = self._resolve_replay(profile, request)
        else:  # Defensive branch for future profile registrations.
            raise AgentSourceCapabilityError(
                f"Provider '{request.provider_id}' is not implemented by AnalysisInputGateway"
            )
        await self.remember(snapshot)
        return snapshot

    async def get(self, snapshot_id: str) -> AnalysisSnapshot | None:
        if self._snapshot_cache is not None:
            value=await self._snapshot_cache.get({'snapshot_id':snapshot_id,'namespace':'agent'})
            if value is None:return None
            from platforms.agent_trading_hub.adapters.repositories.pg_run_repository import PostgresAgentRunRepository
            snapshot=PostgresAgentRunRepository._snapshot_from_payload(value['metadata'],value['bars'])
            canonical=json.dumps([bar.to_dict() for bar in snapshot.closed_bars],sort_keys=True,ensure_ascii=False,separators=(',',':'))
            if snapshot.snapshot_id!=snapshot_id or hashlib.sha256(canonical.encode()).hexdigest()!=snapshot.snapshot_hash:
                from platforms.shared.kernel.errors import AgentSnapshotHashMismatchError
                raise AgentSnapshotHashMismatchError('Cached Agent input scope or checksum does not match')
            return snapshot
        return self._snapshots.get(snapshot_id)

    async def remember(self, snapshot: AnalysisSnapshot) -> None:
        """Warm the process-local cache from the durable snapshot authority.

        The in-process cache keeps the request path fast, but it is never the
        only location in which an Agent input snapshot can be recovered.
        """
        if self._snapshot_cache is not None:
            await self._snapshot_cache.set({'snapshot_id':snapshot.snapshot_id,'namespace':'agent'},
                {'metadata':{**snapshot.to_dict(),'forming_bar':snapshot.forming_bar.to_dict() if snapshot.forming_bar else None},
                 'bars':[bar.to_dict() for bar in snapshot.closed_bars]},300)
        else:self._snapshots[snapshot.snapshot_id] = snapshot

    async def close(self):
        if self._snapshot_cache is not None:await self._snapshot_cache.close()

    async def _resolve_eastmoney(
        self, profile: AnalysisSourceProfile, request: AnalysisInputRequest
    ) -> AnalysisSnapshot:
        result = await self._market_query.execute(
            BarQuery(
                provider_id=request.provider_id,
                instrument_id=request.instrument_id,
                timeframe=request.timeframe,
                adjustment=Adjustment.NONE,
                limit=request.bar_limit,
                include_forming=profile.allow_forming_context and request.include_forming_context,
                cache_policy=CachePolicy.REFRESH if request.refresh else CachePolicy.CACHE_FIRST,
            ),
            allow_refresh=request.refresh,
        )
        closed_bars = tuple(bar for bar in result.bars if bar.is_closed)
        forming_bar = next((bar for bar in reversed(result.bars) if not bar.is_closed), None)
        if not closed_bars:
            raise AgentSnapshotNotClosedError("Agent analysis requires at least one closed market bar")
        if forming_bar is not None and not profile.allow_forming_context:
            raise AgentSnapshotNotClosedError("This source does not allow a forming-bar context")
        return self._build_snapshot(
            profile=profile,
            bars=closed_bars,
            forming_bar=forming_bar,
            observed_at=result.observed_at,
            cache_state=result.cache_status.value,
            fixture_version=None,
            artifact_sha256=None,
        )

    def _resolve_replay(
        self, profile: AnalysisSourceProfile, request: AnalysisInputRequest
    ) -> AnalysisSnapshot:
        if request.instrument_id != BUILTIN_REPLAY_INSTRUMENT:
            raise AgentSourceCapabilityError(
                "The built-in replay fixture currently registers only EQUITY:CN.SSE:600519"
            )
        bars = self._builtin_replay_bars(request.instrument_id, request.timeframe, request.bar_limit)
        return self._build_snapshot(
            profile=profile,
            bars=bars,
            forming_bar=None,
            observed_at=bars[-1].close_time,
            cache_state="REPLAY",
            fixture_version=BUILTIN_REPLAY_VERSION,
            artifact_sha256=self._hash_bars(bars),
        )

    @classmethod
    def _build_snapshot(
        cls,
        *,
        profile: AnalysisSourceProfile,
        bars: tuple[CanonicalMarketBar, ...],
        forming_bar: CanonicalMarketBar | None,
        observed_at: datetime,
        cache_state: str,
        fixture_version: str | None,
        artifact_sha256: str | None,
    ) -> AnalysisSnapshot:
        newest = bars[-1]
        snapshot_hash = cls._hash_bars(bars)
        snapshot_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"xuntradeagent:analysis:{snapshot_hash}"))
        asset_class, venue_id = cls._instrument_parts(newest.instrument_id)
        return AnalysisSnapshot(
            snapshot_id=snapshot_id,
            snapshot_hash=snapshot_hash,
            input_hash=snapshot_hash,
            profile=profile,
            instrument_id=newest.instrument_id,
            asset_class=asset_class,
            venue_id=venue_id,
            timeframe=newest.timeframe.value,
            as_of=newest.close_time,
            observed_at=observed_at,
            cache_state=cache_state,
            quality_status=newest.quality_status.value,
            symbol_mapping_version=newest.source.mapping_version,
            transformer_version=newest.source.transformer_version,
            closed_bars=bars,
            forming_bar=forming_bar,
            fixture_version=fixture_version,
            artifact_sha256=artifact_sha256,
        )

    @staticmethod
    def _hash_bars(bars: tuple[CanonicalMarketBar, ...]) -> str:
        payload = json.dumps(
            [bar.to_dict() for bar in bars], ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    @staticmethod
    def _instrument_parts(instrument_id: str) -> tuple[str, str]:
        parts = instrument_id.split(":", 3)
        if len(parts) < 3:
            raise AgentSourceCapabilityError(f"Invalid canonical instrument_id '{instrument_id}'")
        return parts[0], parts[1]

    @staticmethod
    def _builtin_replay_bars(
        instrument_id: str, timeframe: CanonicalTimeframe, limit: int
    ) -> tuple[CanonicalMarketBar, ...]:
        """Deterministic, closed-only fixture behind the replay source profile.

        The Adapter keeps fixture semantics separate from live data.  Replacing this
        built-in fixture with a Parquet reader later does not affect Agent contracts.
        """
        count = max(1, min(limit, MAX_AGENT_SNAPSHOT_BAR_LIMIT))
        close_time = datetime(2026, 7, 31, 7, tzinfo=timezone.utc)
        interval = {
            CanonicalTimeframe.M1: timedelta(minutes=1),
            CanonicalTimeframe.M5: timedelta(minutes=5),
            CanonicalTimeframe.M15: timedelta(minutes=15),
            CanonicalTimeframe.M30: timedelta(minutes=30),
            CanonicalTimeframe.H1: timedelta(hours=1),
            CanonicalTimeframe.H4: timedelta(hours=4),
            CanonicalTimeframe.D1: timedelta(days=1),
            CanonicalTimeframe.MONTH1: timedelta(days=30),
        }[timeframe]
        source = BarSource(
            provider_id="parquet_replay",
            provider_schema_version="replay-fixture-v1",
            mapping_version="fixture-mapping-v1",
            transformer_version="replay-canonical-v1",
        )
        bars: list[CanonicalMarketBar] = []
        for index in range(count):
            drift = Decimal(index) * Decimal("0.42")
            wave = Decimal((index % 7) - 3) * Decimal("0.18")
            close = Decimal("748.00") + drift + wave
            open_price = close - Decimal("0.16") if index % 3 else close + Decimal("0.08")
            high = max(open_price, close) + Decimal("1.12")
            low = min(open_price, close) - Decimal("0.96")
            item_close = close_time - interval * (count - index - 1)
            bars.append(
                CanonicalMarketBar(
                    instrument_id=instrument_id,
                    timeframe=timeframe,
                    open_time=item_close - interval,
                    close_time=item_close,
                    open=open_price,
                    high=high,
                    low=low,
                    close=close,
                    volume=Decimal("120000") + Decimal(index * 137),
                    turnover=(Decimal("120000") + Decimal(index * 137)) * close,
                    price_currency="CNY",
                    price_basis="LAST",
                    volume_unit="SHARE",
                    is_closed=True,
                    source=source,
                    quality_status=QualityStatus.AVAILABLE,
                )
            )
        return tuple(bars)


class AnalysisInputGatewayFactory:
    """Exact Agent-side source resolver; it never constructs a data Provider."""

    _provider_asset_classes = {
        "eastmoney_public": frozenset({"EQUITY"}),
        "parquet_replay": frozenset({"EQUITY"}),
    }

    def __init__(self, gateway: AnalysisInputGateway) -> None:
        self._gateway = gateway

    def resolve(self, provider_id: str, asset_class: str) -> AnalysisInputGateway:
        self._gateway.get_profile(provider_id)
        allowed = self._provider_asset_classes.get(provider_id, frozenset())
        if asset_class not in allowed:
            raise AgentSourceCapabilityError(
                f"Source '{provider_id}' is not registered for asset class '{asset_class}'"
            )
        return self._gateway
