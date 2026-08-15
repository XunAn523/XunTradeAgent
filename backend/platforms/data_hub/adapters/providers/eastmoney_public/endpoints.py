"""Known EastMoney public-web endpoint mirrors used by this provider.

The public quote service is delivered through several CDN nodes.  Individual
numbered nodes can close a connection even while the public site is available.
Keep this small, reviewed allow-list in the adapter rather than rewriting DNS
or relying on a system-wide proxy.
"""

from __future__ import annotations

from dataclasses import dataclass


EASTMONEY_WEB_TOKEN = "fa5fd1943c7b386f172d6893dbfba10b"


@dataclass(frozen=True, slots=True)
class EastMoneyEndpoint:
    """A fixed HTTPS endpoint and its optional HTTP routing host."""

    url: str
    logical_host: str | None = None


# ``push2delay`` is the stable public mirror observed by PA_Agent.  The
# numbered history node is a bounded fallback if that mirror is unavailable.
LISTED_EQUITIES_ENDPOINTS = (
    EastMoneyEndpoint("https://push2delay.eastmoney.com/api/qt/clist/get"),
    EastMoneyEndpoint("https://push2.eastmoney.com/api/qt/clist/get"),
)

KLINE_ENDPOINTS = (
    EastMoneyEndpoint(
        "https://push2delay.eastmoney.com/api/qt/stock/kline/get",
        logical_host="push2his.eastmoney.com",
    ),
    EastMoneyEndpoint("https://33.push2his.eastmoney.com/api/qt/stock/kline/get"),
)

WATCHLIST_QUOTE_ENDPOINTS = (
    EastMoneyEndpoint("https://push2delay.eastmoney.com/api/qt/ulist.np/get"),
    EastMoneyEndpoint("https://push2.eastmoney.com/api/qt/ulist.np/get"),
)

# Public A-share detail endpoint.  During the exchange session it exposes the
# publicly visible five bid and five ask levels; outside the session the source
# can legitimately return an empty depth object.
ORDER_BOOK_ENDPOINTS = (
    EastMoneyEndpoint("https://push2delay.eastmoney.com/api/qt/stock/get"),
    EastMoneyEndpoint("https://push2.eastmoney.com/api/qt/stock/get"),
)

# Public A-share recent-print endpoint.  It exposes the quote-page's bounded
# transaction tape; no login, private channel, or execution data is used.
TRADE_TAPE_ENDPOINTS = (
    EastMoneyEndpoint("https://push2delay.eastmoney.com/api/qt/stock/details/get"),
    EastMoneyEndpoint("https://push2.eastmoney.com/api/qt/stock/details/get"),
)


def eastmoney_headers(*, referer: str, logical_host: str | None = None) -> dict[str, str]:
    """Return bounded browser-compatible headers for public quote endpoints.

    These headers identify the public quote-page request context; they do not
    bypass authentication, CAPTCHAs, access controls, or rate limits.
    """

    headers = {
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "Referer": referer,
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        ),
    }
    if logical_host:
        headers["Host"] = logical_host
    return headers
