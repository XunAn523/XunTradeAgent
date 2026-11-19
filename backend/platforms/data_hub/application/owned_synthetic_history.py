"""Explicitly owned, predeclared synthetic streams; never a public-data fallback."""
import json
from dataclasses import asdict

from platforms.data_hub.domain.range_delivery import identity
from scripts.synthetic_paper_feed import LABEL,SOURCE,SYNTHETIC_STREAMS
from scripts.register_sse_calendar import register


async def ensure_metadata(connection,instrument_id):
    if instrument_id not in SYNTHETIC_STREAMS:raise ValueError('OWNED_SYNTHETIC_STREAM_NOT_DECLARED')
    if not await connection.fetchval("select to_regclass('core.synthetic_paper_trial') is not null"):
        raise ValueError('OWNED_SYNTHETIC_DATABASE_MARKER_REQUIRED')
    marker=await connection.fetchrow('select database_name,data_label from core.synthetic_paper_trial where singleton')
    if (marker is None or marker['database_name']!=await connection.fetchval('select current_database()') or marker['data_label']!=LABEL):
        raise ValueError('OWNED_SYNTHETIC_DATABASE_PROOF_INVALID')
    descriptor={**SYNTHETIC_STREAMS[instrument_id],'instrument_id':instrument_id,'source':asdict(SOURCE),
        'trend_per_session':'.03','sine_amplitude':'.4','sine_period_divisor':'8','volume':'1000000',
        'data_label':LABEL,'real_alpha_qualified':False,'live_qualified':False}
    async with connection.transaction():
        await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','owned-synthetic-stream:'+instrument_id)
        await connection.execute('''insert into market.instruments(instrument_id,asset_class,venue_id,symbol,display_name,quote_currency,volume_unit)
            values($1,'EQUITY','CN.SSE',$2,$3,'CNY','SHARE') on conflict do nothing''',instrument_id,instrument_id.rsplit(':',1)[-1],LABEL+' · '+instrument_id.rsplit(':',1)[-1])
        prior=await connection.fetchrow('select * from market.synthetic_streams where instrument_id=$1',instrument_id)
        if prior and prior['descriptor_hash']!=identity(descriptor):raise ValueError('OWNED_SYNTHETIC_STREAM_DESCRIPTOR_CHANGED')
        if prior is None:await connection.execute('insert into market.synthetic_streams(instrument_id,descriptor,descriptor_hash) values($1,$2::jsonb,$3)',instrument_id,json.dumps(descriptor),identity(descriptor))
        await register(connection,(instrument_id,),apply=True)
    return descriptor
