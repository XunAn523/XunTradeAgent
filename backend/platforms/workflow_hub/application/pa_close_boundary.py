"""Coordinate daily Paper matching and plan expiry with the existing account lock."""
from datetime import timedelta

from platforms.shared.adapters.postgres.dispatch_repository import decoded

GRACE_SECONDS = 120
TIMEOUT = 'PA_CLOSE_FACT_TIMEOUT'
STALE = 'PA_PRIOR_BAR_AFTER_EXPIRY'


def deadline(valid_until):
    return valid_until + timedelta(seconds=GRACE_SECONDS)


def fill_cutoff(bar, valid_until, now):
    # Delivery time is allowed to lag, but the price range must belong
    # entirely to a session that ended by the approved time.
    if bar.open_time >= valid_until or bar.close_time > valid_until:
        return 'PA_PLAN_EXPIRED_BEFORE_FILL'
    if now < bar.close_time:
        raise ValueError('PA_CLOSE_NOT_REACHED')
    if now >= deadline(valid_until):
        return TIMEOUT
    if now >= valid_until and bar.close_time != valid_until:
        return STALE
    return None


async def close_status(connection, order, valid_until, now):
    """Call under the same account and order locks as the matching transaction.

    The closed-bar cursor is committed with the matching decision, including
    when the limit was not hit. Never block the matcher while waiting for it.
    """
    ctx = decoded(order['execution_context'])
    if ctx['timeframe'] != '1d' or ctx['instrument_id'] != order['instrument_id']:
        raise ValueError('PA_CLOSE_SCOPE_CHANGED')
    session = await connection.fetchrow("""
        select s.open_at, b.open_time is not null as processed
        from market.market_calendar_sessions s
        left join trading.paper_market_bars b
          on b.provider_id=$3 and b.instrument_id=$4 and b.timeframe=$5
          and b.open_time=s.open_at and b.close_time=s.close_at
          and b.trading_session=s.trading_date
        where s.calendar_id=$1 and s.calendar_version=$2 and s.is_trading_day
          and s.close_at=$6 and s.open_at>=$7
        """, ctx['calendar_id'],ctx['calendar_version'],ctx['provider_id'],ctx['instrument_id'],
        ctx['timeframe'],valid_until,order['submitted_at'])
    if session is None:
        return 'NOT_APPLICABLE'
    if session['processed']:
        return 'PROCESSED'
    return TIMEOUT if now >= deadline(valid_until) else 'WAITING_CLOSE'
