from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
import os

from apps.market_gateway.config import MarketGatewaySettings
from platforms.data_hub.adapters.cache.memory_market_cache import MemoryMarketCache
from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore
from platforms.data_hub.adapters.cache.in_process_singleflight import InProcessSingleFlight
from platforms.data_hub.adapters.cache.redis_market_cache import RedisMarketCache
from platforms.data_hub.adapters.cache.redis_singleflight_coordinator import RedisSingleFlightCoordinator
from platforms.data_hub.adapters.providers.eastmoney_public.client import EastMoneyHttpClient
from platforms.data_hub.adapters.providers.eastmoney_public.provider import EastMoneyProvider
from platforms.data_hub.adapters.providers.sina_public.provider import SinaPublicProvider
from platforms.data_hub.adapters.providers.tencent_public.provider import TencentUsPublicProvider
from platforms.data_hub.adapters.providers.tencent_public.china import TencentChinaProvider
from platforms.data_hub.adapters.rate_limit.in_memory_provider_limiter import InMemoryProviderLimiter
from platforms.data_hub.adapters.rate_limit.redis_provider_limiter import RedisProviderLimiter
from platforms.data_hub.adapters.repositories.postgres.market_calendar_repository import ChinaEquityCalendarReader
from platforms.data_hub.adapters.repositories.postgres.instrument_catalog_repository import (
    PostgresInstrumentCatalogRepository,
)
from platforms.data_hub.adapters.repositories.postgres.watchlist_repository import (
    PostgresWatchlistRepository,
)
from platforms.data_hub.adapters.repositories.postgres.market_ingestion_repository import (
    PostgresMarketIngestionRepository,
)
from platforms.data_hub.adapters.repositories.postgres.postgres_market_calendar_reader import (
    PostgresMarketCalendarReader,
)
from platforms.data_hub.adapters.repositories.postgres.seeded_catalog_repository import SeededInstrumentCatalogRepository
from platforms.data_hub.adapters.repositories.multi_market_calendar_reader import MultiMarketCalendarReader
from platforms.data_hub.adapters.repositories.public_market_catalog_repository import PublicMarketCatalogRepository
from platforms.data_hub.adapters.repositories.in_memory_watchlist_repository import (
    InMemoryWatchlistRepository,
)
from platforms.data_hub.application.query_bars import MarketQueryService
from platforms.data_hub.application.query_order_book import OrderBookQueryService
from platforms.data_hub.application.query_trade_tape import TradeTapeQueryService
from platforms.data_hub.application.manage_watchlist import ManageWatchlist
from platforms.data_hub.application.market_data_collector import MarketDataCollector
from platforms.data_hub.application.search_catalog_instruments import SearchCatalogInstruments
from platforms.data_hub.ports.history_reader import CanonicalHistoryReader
from platforms.data_hub.factories.data_source_factory import DataSourceFactory
from platforms.data_hub.factories.format_transformer_factory import (
    FormatTransformerFactory,
    TransformerRegistration,
)
from platforms.data_hub.factories.timeframe_mapping_factory import TimeframeMappingFactory
from platforms.data_hub.transformers.eastmoney_kline_v1 import EastMoneyKlineV1Transformer
from platforms.data_hub.transformers.delimited_ohlcv_v1 import DelimitedOhlcvV1Transformer
from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.market_data_kind import MarketDataKind


@dataclass(frozen=True, slots=True)
class MarketGatewayServices:
    query_bars: MarketQueryService
    query_order_book: OrderBookQueryService
    query_trade_tape: TradeTapeQueryService
    watchlist: ManageWatchlist
    collector: MarketDataCollector
    search_instruments: SearchCatalogInstruments
    providers: DataSourceFactory
    catalog_backend: str
    watchlist_backend: str
    fact_store_backend: str
    history_reader: CanonicalHistoryReader | None = None
    _close_callbacks: tuple[Callable[[], Awaitable[None]], ...] = field(default=())

    async def close(self) -> None:
        await self.collector.close()
        await self.watchlist.close()
        await self.search_instruments.close()
        for callback in self._close_callbacks:
            await callback()


def build_services(settings: MarketGatewaySettings | None = None) -> MarketGatewayServices:
    settings = settings or MarketGatewaySettings.from_environment()
    timeframe_mapping = TimeframeMappingFactory()
    provider = EastMoneyProvider(EastMoneyHttpClient(), timeframe_mapping)
    sina_provider = SinaPublicProvider()
    tencent_us_provider = TencentUsPublicProvider()
    providers = DataSourceFactory([provider, sina_provider, tencent_us_provider, TencentChinaProvider()])
    transformers = FormatTransformerFactory(
        [
            TransformerRegistration(
                asset_class=AssetClass.EQUITY,
                data_kind=MarketDataKind.BAR,
                transformer=EastMoneyKlineV1Transformer(),
            ),
            TransformerRegistration(
                asset_class=AssetClass.EQUITY,
                data_kind=MarketDataKind.BAR,
                transformer=DelimitedOhlcvV1Transformer("tencent_cn_public", "tencent-cn-kline-v1"),
            ),
            TransformerRegistration(
                asset_class=AssetClass.EQUITY,
                data_kind=MarketDataKind.BAR,
                transformer=DelimitedOhlcvV1Transformer("tencent_us_public", "tencent-us-kline-v2"),
            ),
            TransformerRegistration(
                asset_class=AssetClass.FUTURE,
                data_kind=MarketDataKind.BAR,
                transformer=DelimitedOhlcvV1Transformer("sina_public", "sina-public-kline-v2"),
            ),
            TransformerRegistration(
                asset_class=AssetClass.FX_SPOT,
                data_kind=MarketDataKind.BAR,
                transformer=DelimitedOhlcvV1Transformer("sina_public", "sina-public-kline-v2"),
            ),
        ]
    )
    close_callbacks: list[Callable[[], Awaitable[None]]] = []
    if settings.cache_backend == "redis":
        cache = RedisMarketCache.from_url(settings.redis_url)
        coordination=cache.client
        if os.getenv('XUNTRADE_STACK_PROFILE','').casefold()=='unified':
            from redis.asyncio import Redis
            coordination=Redis.from_url(os.environ['REDIS_COORDINATION_URL'],decode_responses=True,
                socket_connect_timeout=2,socket_timeout=2,max_connections=16)
            close_callbacks.append(coordination.aclose)
        limiter = RedisProviderLimiter(
            coordination,
            rate_per_second=settings.provider_rate_per_second,
            burst=settings.provider_burst,
            max_inflight=settings.provider_max_inflight,
            failure_threshold=settings.provider_failure_threshold,
            circuit_break_seconds=settings.provider_circuit_break_seconds,
        )
        singleflight = RedisSingleFlightCoordinator(coordination)
        close_callbacks.append(cache.close)
    elif settings.cache_backend == "memory":
        cache = MemoryMarketCache()
        limiter = InMemoryProviderLimiter(
            rate_per_second=settings.provider_rate_per_second,
            burst=settings.provider_burst,
            max_inflight=settings.provider_max_inflight,
            failure_threshold=settings.provider_failure_threshold,
            circuit_break_seconds=settings.provider_circuit_break_seconds,
        )
        singleflight = InProcessSingleFlight()
    else:
        raise ValueError("MARKET_CACHE_BACKEND must be 'memory' or 'redis'")
    if settings.catalog_backend == "postgres":
        catalog = PostgresInstrumentCatalogRepository(settings.database_url)
        calendars = PostgresMarketCalendarReader(catalog)
        close_callbacks.append(catalog.close)
    elif settings.catalog_backend == "seeded":
        catalog = SeededInstrumentCatalogRepository()
        calendars = ChinaEquityCalendarReader()
    else:
        raise ValueError("CATALOG_BACKEND must be 'seeded' or 'postgres'")
    if settings.watchlist_backend == "postgres":
        watchlist_repository = PostgresWatchlistRepository(settings.database_url)
        close_callbacks.append(watchlist_repository.close)
    elif settings.watchlist_backend == "memory":
        watchlist_repository = InMemoryWatchlistRepository()
    else:
        raise ValueError("WATCHLIST_BACKEND must be 'memory' or 'postgres'")
    catalog = PublicMarketCatalogRepository(catalog)
    calendars = MultiMarketCalendarReader(calendars)
    fact_store = None
    if settings.market_fact_store == "clickhouse":
        fact_store = ClickHouseMarketFactStore(
            settings.clickhouse_url,
            settings.clickhouse_user,
            settings.clickhouse_password,
        )
        close_callbacks.append(fact_store.close)
    elif settings.market_fact_store != "disabled":
        raise ValueError("MARKET_FACT_STORE must be 'disabled' or 'clickhouse'")
    ingestion_writer = None
    if settings.market_ingestion_backend == "postgres":
        ingestion_writer = PostgresMarketIngestionRepository(settings.database_url)
        close_callbacks.append(ingestion_writer.close)
    elif settings.market_ingestion_backend != "disabled":
        raise ValueError("MARKET_INGESTION_BACKEND must be 'disabled' or 'postgres'")
    query_bars = MarketQueryService(
        catalog,
        calendars,
        providers,
        transformers,
        cache,
        limiter,
        singleflight,
        fact_store,
        ingestion_writer,
    )
    query_order_book = OrderBookQueryService(catalog, providers, limiter, cache)
    query_trade_tape = TradeTapeQueryService(catalog, providers, limiter, cache)
    watchlist = ManageWatchlist(watchlist_repository, catalog, providers)
    collector=MarketDataCollector(query_bars,query_order_book,query_trade_tape,watchlist)
    query_bars.dispatch_collector=collector
    return MarketGatewayServices(
        query_bars=query_bars,
        query_order_book=query_order_book,
        query_trade_tape=query_trade_tape,
        watchlist=watchlist,
        collector=collector,
        search_instruments=SearchCatalogInstruments(catalog, providers),
        providers=providers,
        catalog_backend=settings.catalog_backend,
        watchlist_backend=settings.watchlist_backend,
        fact_store_backend=settings.market_fact_store,
        history_reader=fact_store,
        _close_callbacks=tuple(close_callbacks),
    )
