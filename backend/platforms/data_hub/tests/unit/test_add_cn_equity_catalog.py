import pytest

from platforms.data_hub.adapters.repositories.postgres.instrument_catalog_repository import (
    _search_terms,
)
from scripts.add_cn_equity_catalog import parse_catalog


HEADER = "venue_id,symbol,display_name,source\n"


@pytest.mark.parametrize(("query", "expected"), [
    (" 万科Ａ ", ("万科A", None)),
    ("000002.SZ", ("000002", "CN.SZSE")),
    ("sh600519", ("600519", "CN.SSE")),
    ("９２００００.bj", ("920000", "CN.BSE")),
    ("EQUITY:CN.SSE:600519", ("EQUITY:CN.SSE:600519", None)),
])
def test_exchange_qualified_search(query, expected):
    assert _search_terms(query, "eastmoney_public") == expected
    assert _search_terms("BRK.B", "tencent_us_public") == ("BRK.B", None)


def test_accepts_all_three_venues_and_keeps_leading_zeroes():
    rows = ["CN.SSE,600519,贵州茅台,SSE", "CN.BSE,920000,安徽凤凰,CNINFO_QQ"]
    rows.extend(f"CN.SZSE,{code:06d},测试标的,SZSE" for code in range(1, 2999))
    catalog = parse_catalog((HEADER + "\n".join(rows)).encode("utf-8-sig"))
    assert len(catalog) == 3000
    assert catalog[0][0].provider_symbol == "1.600519"
    assert catalog[1][0].provider_symbol == "0.920000"
    assert catalog[2][0].instrument_id == "EQUITY:CN.SZSE:000001"


@pytest.mark.parametrize("row", [
    "CN.SSE,689009,存托凭证,SSE",
    "CN.SSE,900001,B股,SSE",
    "CN.SZSE,000001,跨市误配,SSE",
    "CN.SZSE,1,丢失前导零,SZSE",
    "CN.BSE,830779,旧代码,CNINFO_QQ",
    "CN.BSE,920305,云创退,CNINFO_QQ",
    "CN.SSE,600000,  ,SSE",
])
def test_rejects_unreviewed_catalog_rows(row):
    with pytest.raises(ValueError, match="Invalid"):
        parse_catalog((HEADER + row).encode())


def test_rejects_duplicate_codes_and_partial_files():
    with pytest.raises(ValueError, match="Duplicate"):
        parse_catalog((HEADER + "CN.SSE,600519,贵州茅台,SSE\n" * 2).encode())
    with pytest.raises(ValueError, match="3000"):
        parse_catalog((HEADER + "CN.SSE,600519,贵州茅台,SSE").encode())
    with pytest.raises(ValueError, match="three exchanges"):
        parse_catalog((HEADER + "".join(
            f"CN.SZSE,{code:06d},测试标的,SZSE\n" for code in range(3000)
        )).encode())
