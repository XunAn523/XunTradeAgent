"""Kafka-owned collection waits for exact CH facts before freezing delivery."""
from datetime import datetime

from platforms.data_hub.adapters.repositories.postgres.market_ingestion_repository import PostgresMarketIngestionRepository
from platforms.data_hub.application.data_policy import resolve_profile,profile_proof
from platforms.data_hub.application.snapshot_service import SnapshotRequest
from platforms.data_hub.domain.data_use import DataUse,require_data_use,DataUseDeniedError
from platforms.data_hub.domain.instrument import AssetClass
from platforms.data_hub.domain.range_delivery import RangeRequest,range_plan,verify_range,identity,content_identity
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.data_hub.ports.history_reader import HistoryRead
from platforms.shared.adapters.analytics import AnalyticsStore
from platforms.shared.adapters.postgres.dispatch_repository import decoded


class RangeDeliveryService:
    def __init__(self,repository,snapshots,reader,history_collector=None):
        self.repository,self.snapshots,self.reader,self.history_collector=repository,snapshots,reader,history_collector
        self.ingestion=PostgresMarketIngestionRepository(repository.database_url)
        self._analytics=None

    @property
    def analytics(self):
        if self._analytics is None:self._analytics=AnalyticsStore(self.repository.database_url)
        return self._analytics

    async def _metadata(self,request):
        pool=await self.repository.pool()
        async with pool.acquire() as c,c.transaction():
            profile=await resolve_profile(c,request.provider_id,'EQUITY')
            require_data_use(request.provider_id,DataUse(request.use),profile=profile)
            descriptor=None
            if request.provider_id=='parquet_replay':
                from platforms.data_hub.application.owned_synthetic_history import ensure_metadata
                descriptor=await ensure_metadata(c,request.instrument_id)
            spec=await c.fetchrow('''select * from market.instrument_trading_specs where instrument_id=$1
                and effective_from<=clock_timestamp() and (effective_to is null or effective_to>clock_timestamp())
                order by effective_from desc,spec_version desc limit 1''',request.instrument_id)
            if spec is None:raise ValueError('RANGE_INSTRUMENT_REFERENCE_REQUIRED')
            calendar=await c.fetchrow('select * from market.market_calendars where calendar_id=$1 and version=$2',spec['market_calendar_id'],spec['market_calendar_version'])
            if calendar is None or calendar['timezone']!='Asia/Shanghai':raise ValueError('RANGE_REVIEWED_CALENDAR_REQUIRED')
            scope={'market_calendar_id':calendar['calendar_id'],'version':calendar['version'],'timezone':calendar['timezone'],
                'effective_from':calendar['effective_from'].isoformat(),'effective_to':calendar['effective_to'].isoformat() if calendar['effective_to'] else None}
            sessions=await c.fetch('''select open_at,close_at,is_trading_day from market.market_calendar_sessions
                where calendar_id=$1 and calendar_version=$2 order by trading_date,session_no limit 10001''',scope['market_calendar_id'],scope['version'])
            if len(sessions)>10000:raise ValueError('RANGE_CALENDAR_RESOURCE_LIMIT')
            return scope,sessions,profile_proof(profile),descriptor

    async def _read(self,request,plan,*,capture=None):
        start=(capture['body']['first_open'] if capture else plan['first_allowed_open'])
        count=(capture['body']['bar_count'] if capture else request.max_bars)
        return await self.reader.read_closed_bars(provider_id=request.provider_id,instrument_id=request.instrument_id,timeframe='1d',
            start_at=datetime.fromisoformat(start),end_at=datetime.fromisoformat(plan['last_required_open']),limit=count+1)

    @staticmethod
    def _owned_versions(request,bars):
        if request.provider_id=='parquet_replay':
            from scripts.synthetic_paper_feed import SOURCE
            if any(row.source!=SOURCE for row in bars):raise ValueError('RANGE_OWNED_SYNTHETIC_SOURCE_VERSION_REQUIRED')

    async def execute(self,grant):
        repo=self.repository;identifier=grant['payload']['delivery_id']
        async with (await repo.pool()).acquire() as c,c.transaction():
            owned=await repo.fenced(c,grant)
            if owned['state']=='READY':return True
            active=await c.fetchval('''select exists(select 1 from market.range_consumers s join workflow.runs r using(run_id)
                where s.delivery_id=$1 and r.generation=s.generation and r.stage=s.stage
                and r.state in ('RUNNING','QUEUED','WAITING','OBSERVING'))''',owned['delivery_id'])
            if not active and await c.fetchval("select to_regclass('pa.range_consumers') is not null"):
                active=await c.fetchval('''select exists(select 1 from pa.range_consumers s join pa.data_requests r using(request_id)
                    where s.delivery_id=$1 and r.state in ('QUEUED','WAITING_DATA'))''',owned['delivery_id'])
        if not active:
            await repo.status(grant,'WAITING_METADATA','RANGE_CONSUMERS_SUSPENDED')
            return True
        delivery=await repo.get(identifier);request=RangeRequest.from_dict(delivery['request'])
        try:calendar,sessions,profile,descriptor=await self._metadata(request)
        except DataUseDeniedError:
            await repo.status(grant,'WAITING_METADATA','RANGE_CURRENT_DATA_USE_DENIED');return True
        except ValueError as error:
            await repo.status(grant,'WAITING_METADATA',str(error));return True
        if delivery['plan'] is None:
            try:plan=range_plan(request,sessions,delivery['created_at'],calendar)
            except ValueError as error:
                await repo.status(grant,'WAITING_METADATA',str(error));return True
            await repo.status(grant,'COLLECTING',None,plan=plan)
        else:plan=delivery['plan']
        if calendar!=plan['calendar']:
            await repo.status(grant,'WAITING_METADATA','RANGE_REFERENCE_VERSION_CHANGED');return True
        now=await (await repo.pool()).fetchval('select clock_timestamp()')
        if now<datetime.fromisoformat(plan['last_required_close']):
            await repo.status(grant,'WAITING_WINDOW','RANGE_WAITING_FOR_DECLARED_CLOSE');return True
        capture=await repo.get_capture(identifier,delivery['generation'])
        if capture is None:
            history=await self._read(request,plan)
            try:
                verification=verify_range(request,plan,history.bars,sessions,now=now)
                self._owned_versions(request,history.bars)
                bars=history.bars;batch=None;origin='REUSED_VERIFIED_CH_RANGE'
            except ValueError:
                if request.provider_id=='parquet_replay':
                    from platforms.data_hub.application.owned_synthetic_history import registered_history
                    cutoff=max(datetime.fromisoformat(plan['as_of']),datetime.fromisoformat(plan['last_required_close']))
                    raw=registered_history(cutoff,sessions,calendar,instrument_id=request.instrument_id)
                else:
                    if self.history_collector is None:
                        await repo.status(grant,'WAITING_METADATA','RANGE_KAFKA_HISTORY_COLLECTOR_REQUIRED');return True
                    raw=await self.history_collector.collect_history(provider_id=request.provider_id,instrument_id=request.instrument_id,
                        timeframe=CanonicalTimeframe.D1,limit=request.max_bars)
                first,last=map(datetime.fromisoformat,(plan['first_allowed_open'],plan['last_required_open']))
                bars=tuple(row for row in raw if first<=row.open_time<=last)[-request.max_bars:]
                try:
                    verification=verify_range(request,plan,bars,sessions,now=await (await repo.pool()).fetchval('select clock_timestamp()'))
                    self._owned_versions(request,bars)
                except ValueError:
                    await repo.status(grant,'WAITING_METADATA','RANGE_SOURCE_PAGE_INCOMPLETE_OR_INVALID');return True
                if request.provider_id=='parquet_replay':batch=await self.ingestion.record_bars(asset_class=AssetClass.EQUITY,bars=bars)
                else:batch=await self.ingestion.find_recorded_batch(asset_class=AssetClass.EQUITY,bars=raw)
                if batch is None:raise ValueError('RANGE_DURABLE_SOURCE_BATCH_REQUIRED')
                origin='PG_OUTBOX_SOURCE_BATCH'
            body={'version':'market-range-capture-v1','origin':origin,'first_open':bars[0].open_time.isoformat(),
                'last_open':bars[-1].open_time.isoformat(),'bar_count':len(bars),'content_hash':verification['content_hash'],
                'source_versions':[dict(zip(('provider_id','provider_schema_version','mapping_version','transformer_version'),values)) for values in sorted({
                    (row.source.provider_id,row.source.provider_schema_version,row.source.mapping_version,row.source.transformer_version) for row in bars})],
                'source_descriptor_hash':identity(descriptor) if descriptor else None,'profile':profile,
                'captured_at':(await (await repo.pool()).fetchval('select clock_timestamp()')).isoformat(),
                'time_evidence':'OBSERVED_CAPTURE_NOT_HISTORICAL_PIT','real_alpha_qualified':False,'live_qualified':False}
            await repo.capture(grant,batch,body)
            capture=await repo.get_capture(identifier,delivery['generation'])
        history=await self._read(request,plan,capture=capture)
        try:
            verification=verify_range(request,plan,history.bars,sessions,now=await (await repo.pool()).fetchval('select clock_timestamp()'))
            self._owned_versions(request,history.bars)
            if verification['content_hash']!=capture['body']['content_hash']:raise ValueError('SOURCE_CAPTURE_DIFFERS')
        except ValueError:
            await repo.status(grant,'WAITING_CH','RANGE_EXACT_CH_CONTENT_NOT_READY');return False
        rows=history.bars
        frozen=HistoryRead(rows,history.high_watermark,history.quality_summary,'VERIFIED_CLICKHOUSE_RANGE')
        fingerprint=identity({'provider':request.provider_id,'instrument':request.instrument_id,'content':verification['content_hash'],
            'profile':profile,'calendar':calendar})
        snapshot=await self.snapshots.create(SnapshotRequest(request.provider_id,request.instrument_id,CanonicalTimeframe.D1,
            min_bars=len(rows),max_bars=len(rows),start_at=rows[0].open_time,end_at=rows[-1].open_time),
            idempotency_key='verified-range:'+fingerprint,frozen_history=frozen,allow_collection=False)
        snapshot,stored=await self.snapshots.read_rows(snapshot['snapshot_id'],DataUse(request.use))
        quality=await self.snapshots.read_quality_report(snapshot['snapshot_id'],DataUse(request.use))
        if content_identity(stored)!=verification['content_hash'] or quality['quality_summary']!={'AVAILABLE':len(rows)}:
            raise ValueError('RANGE_FROZEN_SNAPSHOT_DIFFERS')
        proof=snapshot['provenance']['calendar']
        if proof['market_calendar_id']!=calendar['market_calendar_id'] or proof['version']!=calendar['version']:
            raise ValueError('RANGE_SNAPSHOT_REFERENCE_CHANGED')
        manifest={'version':'market-range-delivery-v1','delivery_id':identifier,'generation':delivery['generation'],
            'request_hash':delivery['request_hash'],'range':verification,'snapshot_id':snapshot['snapshot_id'],'snapshot_hash':snapshot['snapshot_hash'],
            'snapshot_rows_hash':identity(stored),
            'capture_hash':capture['body_hash'],'source_origin':capture['body']['origin'],'captured_at':capture['body']['captured_at'],
            'observed_at':capture['body']['captured_at'],
            'data_origin':'OWNED_SYNTHETIC' if descriptor else 'PUBLIC_RESEARCH_ONLY','known_at_evidence':'OBSERVED_CAPTURE_NOT_HISTORICAL_PIT',
            'real_alpha_qualified':False,'live_qualified':False,'decision_source':'DATA_DELIVERY_NOT_ORDER_AUTHORITY'}
        projection=await self.analytics.observe('data-range',identifier,{'series':{'deliveries':[manifest]}})
        await repo.complete(grant,snapshot,manifest,projection)
        return True

    async def close(self):
        await self.ingestion.close()
        if self._analytics is not None:await self._analytics.close()
