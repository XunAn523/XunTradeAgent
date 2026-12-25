"""Bounded public history shared by the market panel and read-only Q&A."""
from datetime import date


async def tick_history(services, provider: str, instrument: str, kind: str, limit: int, day: date | None = None):
    source = services.providers.create(provider)
    supported = kind == "quote" or (
        any(k.value == "TICK" for k in source.capabilities().supported_data_kinds)
        and not (provider == "tencent_cn_public" and instrument.startswith("EQUITY:CN.BSE:"))
    )
    reader = services.history_reader
    rows = []
    if supported and reader is not None:
        rows = await reader.read_ticks(provider, instrument, kind, limit, day.isoformat() if day else None)
    state = ("UNSUPPORTED" if not supported else "HISTORY_DISABLED" if reader is None else
             "AVAILABLE" if rows else "NO_OBSERVATIONS")
    return {"provider_id": provider, "instrument_id": instrument, "kind": kind, "state": state,
            "time_basis": ("LOCAL_OBSERVATION" if kind == "quote" else
                           "TIME_WITH_INFERRED_DAY" if provider == "eastmoney_public" else "SOURCE_SESSION"),
            "quantity_unit": "SOURCE" if provider == "eastmoney_public" else
                             "SHARE" if provider == "tencent_cn_public" else "SOURCE",
            "coverage": "SAMPLED_L1" if kind == "quote" else "PUBLIC_RECENT_PRINTS",
            "day": day, "timezone": "Asia/Shanghai", "rows": rows}
