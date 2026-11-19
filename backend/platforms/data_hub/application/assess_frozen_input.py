"""Data Hub-owned, server-side quality and provenance assessment for frozen input."""
from datetime import datetime
from decimal import Decimal, InvalidOperation


async def assess_frozen_input(connection, snapshot, rows, *, instrument_id, technical_paper=False,
                              minimum=200,maximum=10000,provider_id=None,start_at=None,end_at=None):
    proof=snapshot['provenance']
    if not snapshot.get('quality_report_artifact_id'):
        raise ValueError('DATA_QUALITY_REPORT_REQUIRED')
    if (snapshot['bar_count']!=len(rows) or len(snapshot['members'])!=1
            or snapshot['members'][0]['instrument_id']!=instrument_id
            or snapshot['members'][0]['timeframe']!='1d'):
        raise ValueError('DATA_SNAPSHOT_MEMBERS_DIFFER')
    if not minimum<=len(rows)<=maximum or any(row['instrument_id']!=instrument_id or row['timeframe']!='1d'
            or not row['is_closed'] or row['quality_status']!='AVAILABLE' for row in rows):
        raise ValueError('DATA_SCOPE_OR_QUALITY_INVALID')
    try:
        for row in rows:
            opened,high,low,closed,volume=(Decimal(str(row[name])) for name in ('open','high','low','close','volume'))
            if (any(not value.is_finite() for value in (opened,high,low,closed,volume))
                    or min(opened,high,low,closed)<=0 or volume<0
                    or high<max(opened,closed,low) or low>min(opened,closed,high)):
                raise ValueError('DATA_OHLCV_INVALID')
    except (InvalidOperation,KeyError,TypeError) as error:
        raise ValueError('DATA_OHLCV_INVALID') from error
    if (proof['adjustment']!='RAW' or proof['price_currency']!=['CNY'] or proof['price_basis']!=['LAST']
            or proof['volume_unit']!=['SHARE'] or (provider_id and proof['provider_id']!=provider_id)):
        raise ValueError('DATA_SOURCE_OR_UNITS_INVALID')
    calendar=proof.get('calendar',{})
    now=await connection.fetchval('select clock_timestamp()')
    first,last=(datetime.fromisoformat(rows[i]['open_time']) for i in (0,-1))
    lower=start_at or first
    upper=end_at or datetime.fromisoformat(rows[-1]['close_time'])
    sessions=await connection.fetch("""select min(open_at) as open_at,max(close_at) as close_at
        from market.market_calendar_sessions where calendar_id=$1 and calendar_version=$2 and is_trading_day
        and trading_date between $3::timestamptz::date-1 and $4::timestamptz::date+1
        group by trading_date order by open_at""",calendar.get('market_calendar_id','UNKNOWN'),calendar.get('version','UNKNOWN'),lower,upper)
    sessions=[s for s in sessions if s['open_at'] is not None and lower<=s['open_at']<upper and s['close_at']<=now]
    if len(sessions)!=len(rows) or any(datetime.fromisoformat(r['open_time'])!=s['open_at']
            or datetime.fromisoformat(r['close_time'])!=s['close_at'] or s['close_at']>now for r,s in zip(rows,sessions)):
        raise ValueError('DATA_CALENDAR_OR_CLOSURE_INVALID')
    provider=proof['provider_id']
    origin='PUBLIC_WEB' if provider!='parquet_replay' else 'REPLAY_UNCLASSIFIED'
    synthetic_source={'provider_id':'parquet_replay','provider_schema_version':'SYNTHETIC_PAPER_V1',
                      'mapping_version':'synthetic-daily-v1','transformer_version':'synthetic-daily-v1'}
    if provider=='parquet_replay' and all(r['source']==synthetic_source for r in rows):
        if await connection.fetchval("select to_regclass('core.synthetic_paper_trial')"):
            marker=await connection.fetchrow('select database_name,data_label from core.synthetic_paper_trial where singleton')
            if marker and marker['database_name']==await connection.fetchval('select current_database()'):
                from scripts.synthetic_paper_feed import LABEL
                if marker['data_label']==LABEL:origin='OWNED_SYNTHETIC'
    if technical_paper and origin!='OWNED_SYNTHETIC':
        raise ValueError('OWNED_SYNTHETIC_PROOF_REQUIRED')
    if (start_at and first<start_at) or (end_at and last>=end_at):
        raise ValueError('DATA_REQUEST_RANGE_MISMATCH')
    return {'contract_version':'workflow-data-delivery-v1','snapshot_id':snapshot['snapshot_id'],
            'snapshot_hash':snapshot['snapshot_hash'],'provider_id':proof['provider_id'],'data_origin':origin,
            'quality_report_artifact_id':snapshot['quality_report_artifact_id'],'bar_count':len(rows),
            'start_at':rows[0]['open_time'],'end_at':rows[-1]['close_time'],'calendar':calendar,
            'frozen_allowed_uses':proof['data_use']['allowed_uses'],'checked_for_use':'FACTOR','execution_qualified':False,
            'known_at_evidence':'SNAPSHOT_OBSERVED_NOT_HISTORICAL_PIT',
            'checked_at':now.isoformat()}
