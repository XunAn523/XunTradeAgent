from dataclasses import replace
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService, SnapshotRequest
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.history_reader import HistoryRead


def inputs():
    bars = AnalysisInputGateway._builtin_replay_bars("EQUITY:CN.SSE:600519", CanonicalTimeframe.D1, 5)
    request = SnapshotRequest("parquet_replay", bars[0].instrument_id, CanonicalTimeframe.D1,
                              min_bars=2, max_bars=5, start_at=bars[1].open_time, end_at=bars[3].open_time)
    return request, bars


async def test_snapshot_fallback_enforces_requested_time_range():
    request, bars = inputs()
    query = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(bars=tuple(reversed(bars)))))
    service = DatasetSnapshotService(database_url="", artifact_store=None, query_bars=query, history_reader=None)
    read = await service._load_history(request)
    assert read.bars == bars[1:4]


async def test_snapshot_passes_explicit_source_to_history_reader():
    request, bars = inputs()
    reader = SimpleNamespace(read_closed_bars=AsyncMock(return_value=HistoryRead(bars[1:4], {}, {})))
    query = SimpleNamespace(execute=AsyncMock(side_effect=AssertionError("Unexpected fallback")))
    service = DatasetSnapshotService(database_url="", artifact_store=None, query_bars=query, history_reader=reader)
    assert (await service._load_history(request)).bars == bars[1:4]
    assert reader.read_closed_bars.call_args.kwargs["provider_id"] == "parquet_replay"


@pytest.mark.parametrize("violation", ["source", "instrument", "duplicate", "timeframe", "forming"])
def test_snapshot_rejects_incompatible_history(violation):
    request, bars = inputs()
    bar = bars[1]
    bad = {
        "source": replace(bar, source=replace(bar.source, provider_id="other")),
        "instrument": replace(bar, instrument_id="EQUITY:OTHER:1"),
        "duplicate": bar,
        "timeframe": replace(bar, timeframe=CanonicalTimeframe.H1),
        "forming": replace(bar, is_closed=False),
    }[violation]
    with pytest.raises(ValueError):
        DatasetSnapshotService._validate_history(request, (bar, bad))


@pytest.mark.parametrize("changes", [{"open": Decimal("NaN")}, {"high": Decimal("1")},
    {"volume": Decimal("-1")}, {"revision": 0}, {"revision": True}])
def test_snapshot_rejects_invalid_canonical_numeric_input(changes):
    request, bars = inputs()
    with pytest.raises(ValueError, match="invalid OHLC"):
        DatasetSnapshotService._validate_history(request, (replace(bars[1], **changes),))


async def test_cache_and_fact_reads_preserve_the_same_content_and_quality():
    request, bars = inputs()
    query = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(bars=bars)))
    cache = DatasetSnapshotService(database_url="", artifact_store=None, query_bars=query, history_reader=None)
    expected = bars[1:4]
    reader = SimpleNamespace(read_closed_bars=AsyncMock(return_value=HistoryRead(expected,
        {bar.open_time.isoformat(): bar.revision for bar in expected}, {"AVAILABLE": 3})))
    fact = DatasetSnapshotService(database_url="", artifact_store=None, query_bars=query, history_reader=reader)
    cached, persisted = await cache._load_history(request), await fact._load_history(request)
    assert cached.bars == persisted.bars and cached.quality_summary == persisted.quality_summary
    assert cached.high_watermark == persisted.high_watermark
