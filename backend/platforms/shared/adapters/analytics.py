"""Fixed-input projections: PG manifests, frozen artifacts, Kafka dispatch and CH series."""
import asyncio
from datetime import datetime,timezone
from decimal import Decimal
import hashlib
import json
import os
from uuid import UUID,uuid5

from platforms.shared.adapters.postgres.dispatch_repository import DispatchRepository,decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.kernel.errors import DataHubError


def canonical(value):
    return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,default=str,allow_nan=False)


def digest(value):return hashlib.sha256(canonical(value).encode()).hexdigest()


def instant(value):
    if value is None:return None
    parsed=value if isinstance(value,datetime) else datetime.fromisoformat(str(value).replace('Z','+00:00'))
    if parsed.tzinfo is None:raise ValueError('Series timestamps must include their timezone')
    return parsed.astimezone(timezone.utc)


class AnalyticsUnavailable(DataHubError):
    code='ANALYTICS_UNAVAILABLE'
    status_code=503


class AnalyticsStore:
    def __init__(self,database_url):
        self.repository=DispatchRepository(database_url)
        from apps.mvp_service.config import MvpResearchSettings
        from apps.mvp_service.bootstrap import build_artifact_store
        from platforms.shared.adapters.postgres.artifact_repository import PostgresArtifactRepository
        from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore
        settings=MvpResearchSettings.from_environment()
        self.files=build_artifact_store(settings)
        self.artifacts=PostgresArtifactRepository(database_url)
        self.facts=ClickHouseMarketFactStore(os.environ['CLICKHOUSE_URL'],os.environ['CLICKHOUSE_USER'],os.environ['CLICKHOUSE_PASSWORD'],
            connect_timeout=3,read_timeout=20,query_retries=0)

    @staticmethod
    async def enqueue_ref(connection,kind,aggregate_id,source_ref):
        identity=digest({'event_id':source_ref['event']['event_id']}) if kind=='order' else digest(source_ref)
        await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','projection:'+kind+':'+str(aggregate_id)+':'+identity)
        row=await connection.fetchrow('''insert into core.analytics_projections(projection_id,tenant_id,kind,aggregate_id,source_identity,source_ref)
            values($1::uuid,$2::uuid,$3,$4,$5,$6::jsonb)
            on conflict(tenant_id,kind,aggregate_id,source_identity) do update set source_ref=core.analytics_projections.source_ref
            returning projection_id''',new_uuid7(),LOCAL_TENANT_ID,kind,str(aggregate_id),identity,canonical(source_ref))
        identifier=str(row['projection_id'])
        await DispatchRepository.enqueue_in(connection,'projection',identifier,identifier,{'projection_id':identifier})
        return identifier

    async def observe(self,kind,aggregate_id,body):
        raw=canonical(body).encode()
        if len(raw)>32*1024**2:raise ValueError('Observation archive exceeds its byte budget')
        identity={'body_hash':hashlib.sha256(raw).hexdigest()}
        pool=await self.repository.pool()
        existing=await pool.fetchval('select projection_id from core.analytics_projections where tenant_id=$1::uuid and kind=$2 and aggregate_id=$3 and source_identity=$4',LOCAL_TENANT_ID,kind,str(aggregate_id),digest(identity))
        if existing:return str(existing)
        artifact=await self.files.put_immutable(raw,tenant_id=LOCAL_TENANT_ID,artifact_id=new_uuid7(),
            kind='analytics.observation',content_type='application/json',retention_class='research-audit')
        artifact=await self.artifacts.register(artifact,metadata=identity)
        async with pool.acquire() as connection,connection.transaction():
            identifier=await self.enqueue_ref(connection,kind,aggregate_id,identity)
            await connection.execute('update core.analytics_projections set artifact_id=$2::uuid,body_hash=$3 where projection_id=$1::uuid and artifact_id is null',identifier,artifact.artifact_id,artifact.sha256)
        return identifier

    async def read_series(self,projection_id):
        query='''select series,ordinal,point_hash,payload from research_data.series_points_latest_v2
            where tenant_id={tenant:UUID} and projection_id={projection:UUID} order by series,ordinal
            limit 50001 settings max_result_bytes=67108864,max_execution_time=15'''
        try:
            client=await self.facts._get_client()
            result=await asyncio.to_thread(client.query,query,parameters={'tenant':LOCAL_TENANT_ID,'projection':str(projection_id)})
        except Exception as error:raise AnalyticsUnavailable('ClickHouse series is unavailable') from error
        series={}
        seen=set()
        if len(result.result_rows)>50000:raise AnalyticsUnavailable('Use the paginated series API for this projection')
        for name,ordinal,point_hash,payload in result.result_rows:
            if isinstance(point_hash,bytes):point_hash=point_hash.decode('ascii')
            if (name,ordinal) in seen:raise AnalyticsUnavailable('Conflicting time-series point versions')
            seen.add((name,ordinal))
            point=json.loads(payload)
            if digest(point)!=point_hash:raise AnalyticsUnavailable('Time-series point checksum mismatch')
            if ordinal!=len(series.setdefault(name,[])):raise AnalyticsUnavailable('Time-series ordinal gap')
            series[name].append(point)
        return series

    async def read_points(self,projection_id,name,offset=0,limit=1000):
        if not 0<=offset<=1000000 or not 1<=limit<=5000 or not 1<=len(name)<=160:raise ValueError('Invalid series page bounds')
        query='''select ordinal,point_hash,payload from research_data.series_points_latest_v2
            where tenant_id={tenant:UUID} and projection_id={projection:UUID} and series={series:String}
              and ordinal>={offset:UInt32} and ordinal<{end:UInt32} order by ordinal
            settings max_result_bytes=16777216,max_execution_time=15'''
        try:
            client=await self.facts._get_client()
            result=await asyncio.to_thread(client.query,query,parameters={'tenant':LOCAL_TENANT_ID,'projection':str(projection_id),'series':name,'offset':offset,'end':offset+limit})
        except Exception as error:raise AnalyticsUnavailable('ClickHouse series page is unavailable') from error
        points=[]
        for ordinal,checksum,raw in result.result_rows:
            if isinstance(checksum,bytes):checksum=checksum.decode('ascii')
            point=json.loads(raw)
            if ordinal!=offset+len(points) or digest(point)!=checksum:raise AnalyticsUnavailable('Series page has conflicting values or an ordinal gap')
            points.append(point)
        return points

    async def body(self,row):
        if row['artifact_id'] is not None:
            artifact=await self.artifacts.find(str(row['artifact_id']))
            if artifact is None:raise ValueError('Projection archive metadata is missing')
            raw=await self.files.open_verified(artifact)
            if hashlib.sha256(raw).hexdigest()!=row['body_hash']:raise ValueError('Projection archive hash mismatch')
            return json.loads(raw)
        kind,identifier,reference=row['kind'],row['aggregate_id'],decoded(row['source_ref'])
        pool=await self.repository.pool()
        if kind=='workflow-paper-session':
            stored=await pool.fetchrow('select receipt,receipt_hash from workflow.paper_sessions where session_id=$1::uuid',identifier)
            if stored is None:raise ValueError('Workflow Paper session is missing')
            from platforms.factor_hub.domain.mining_contracts import canonical_hash
            receipt=decoded(stored['receipt'])
            if canonical_hash(receipt)!=stored['receipt_hash'] or stored['receipt_hash']!=reference['receipt_hash']:
                raise ValueError('Workflow Paper session checksum mismatch')
            return {'receipt_hash':stored['receipt_hash'],'series':{'sessions':[receipt]}}
        if kind in {'legacy','agent-input'}:
            artifact=await self.artifacts.find(reference['artifact_id'])
            if artifact is None or artifact.sha256!=reference['sha256']:raise ValueError('Legacy archive identity differs')
            return json.loads(await self.files.open_verified(artifact))
        if kind=='backtest':
            stored=await pool.fetchrow('select result_json,result_hash from trading.versioned_backtest_runs where run_id=$1::uuid and tenant_id=$2::uuid',identifier,LOCAL_TENANT_ID)
            body=decoded(stored['result_json'])
            from platforms.factor_hub.domain.mining_contracts import canonical_hash
            if canonical_hash(body)!=stored['result_hash'] or stored['result_hash']!=reference['result_hash']:
                raise ValueError('Frozen backtest report checksum mismatch')
            return body
        if kind=='mining':return await self.mining_body(identifier,reference)
        if kind=='signal':
            table='strategy.paper_signal_runs' if reference['source']=='paper' else 'strategy.user_strategy_evaluation_runs'
            key='signal_id' if reference['source']=='paper' else 'run_id'
            stored=await pool.fetchrow('select * from '+table+' where '+key+'=$1::uuid and tenant_id=$2::uuid',identifier,LOCAL_TENANT_ID)
            if stored is None:raise ValueError('Frozen strategy signal is missing')
            body={name:decoded(value) if name.endswith(('_json','_context','_result')) and isinstance(value,str) else value for name,value in dict(stored).items()}
            field='input_hash' if reference['source']=='user' else 'result_hash'
            if body[field]!=reference[field]:raise ValueError('Strategy signal identity differs')
            from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
            snapshots=DatasetSnapshotService(database_url=self.repository.database_url,artifact_store=self.files,query_bars=None,history_reader=None)
            try:snapshot=await snapshots.get(str(body['dataset_snapshot_id']))
            finally:await snapshots.close()
            if snapshot is None:raise ValueError('Signal snapshot metadata is missing')
            if len(snapshot['members'])==1:body['instrument_id']=snapshot['members'][0]['instrument_id']
            return body
        if kind=='order':
            account=await pool.fetchval('select i.account_id from trading.orders o join trading.order_intents i using(order_intent_id) where o.order_id=$1::uuid',identifier)
            if account is None:raise ValueError('Order projection account is missing')
            return {'event':reference['event'],'account_id':str(account),'order_id':identifier}
        raise ValueError('Unsupported projection source')

    async def mining_body(self,identifier,reference):
        from platforms.factor_hub.adapters.mining_artifacts import MiningArtifacts
        from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
        from platforms.data_hub.domain.data_use import DataUse
        pool=await self.repository.pool()
        run=await pool.fetchrow('select * from factor.mining_runs where run_id=$1::uuid and tenant_id=$2::uuid',identifier,LOCAL_TENANT_ID)
        if run is None or run['state']!='SUCCEEDED' or run['request_hash']!=reference['request_hash']:raise ValueError('Mining result identity differs')
        summary=decoded(run['summary_json'])
        snapshots=DatasetSnapshotService(database_url=self.repository.database_url,artifact_store=self.files,query_bars=None,history_reader=None)
        artifacts=MiningArtifacts(self.repository.database_url,self.files)
        try:
            source=decoded(run['request_json'])
            snapshot_id=source.get('snapshot_id') or run['dataset_snapshot_id'] or summary.get('dataset_snapshot_id') or summary.get('snapshot_id')
            if not snapshot_id:
                refs=summary.get('registered',[])
                row=await pool.fetchrow('select dataset_snapshot_id from factor.factor_revisions where factor_id=$1::uuid and revision=$2',refs[0]['factor_id'],refs[0]['revision']) if refs else None
                snapshot_id=str(row['dataset_snapshot_id']) if row else None
            if not snapshot_id:raise ValueError('Mining input snapshot reference is missing')
            snapshot,bars=await snapshots.read_rows(str(snapshot_id),DataUse.FACTOR)
            factors=[]
            for ref in summary.get('registered',[]):
                revision=await pool.fetchrow('select r.metrics,r.execution_definition,d.formula_hash from factor.factor_revisions r join factor.factor_definitions d using(factor_id) where r.factor_id=$1::uuid and r.revision=$2',ref['factor_id'],ref['revision'])
                metrics=decoded(revision['metrics'])
                values=await artifacts.get(metrics['values_artifact_id'],run_id=identifier,request_hash=run['request_hash'],role='values.'+str(metrics['trial_sequence']))
                if values['snapshot_hash']!=snapshot['snapshot_hash']:raise ValueError('Factor values snapshot differs')
                if values['definition']!=decoded(revision['execution_definition']):raise ValueError('Factor value formula differs from its fixed revision')
                raw=values['values']
                vector=raw.get('values') if isinstance(raw,dict) else raw
                if not isinstance(vector,list) or len(vector)!=len(bars):raise ValueError('Factor vector length differs')
                factors.append({'factor_id':ref['factor_id'],'revision':ref['revision'],'values':vector,'metrics':metrics,'formula_hash':revision['formula_hash']})
            return {'run_id':identifier,'snapshot':snapshot,'bars':[{'open_time':bar['open_time']} for bar in bars],
                    'factors':factors,'summary':summary,'created_at':run['completed_at']}
        finally:await snapshots.close();await artifacts.close()

    @staticmethod
    def series(kind,body):
        if kind in {'workflow-research','workflow-paper-session','data-range','pa-analysis'}:return body['series']
        if kind=='agent-input':return {'bars':body['bars']}
        if kind=='legacy':
            # Historical zero-cost reports retain their own semantics and original archive.
            result={'report':[body]}
            for name in ('equity_curve','trades','positions','coefficient_series','candidates'):
                if isinstance(body.get(name),list):result[name]=body[name]
            return result
        if kind=='backtest':return {name:body[name] for name in ('equity_curve','trades','observations','rejected','decisions') if name in body}
        if kind=='mining':
            result={'factor-search':[body['summary']]}
            for item in body['factors']:
                result['factor:'+item['factor_id']+':'+str(item['revision'])]=[
                    {'open_time':bar['open_time'],'value':value,'valid':value is not None,'factor_id':item['factor_id'],'revision':item['revision'],
                     'snapshot_id':body['snapshot']['snapshot_id'],'instrument_id':body['snapshot']['members'][0]['instrument_id']}
                    for bar,value in zip(body['bars'],item['values'])]
            return result
        if kind=='tape':return {'trade-prints':body['trades']}
        if kind=='quotes':return {'quotes':body['quotes']}
        if kind=='bars':return {'bars':body['bars'],'quality':[{'open_time':bar['open_time'],'quality_status':bar.get('quality_status','UNKNOWN')} for bar in body['bars']]}
        return {kind:[body]}

    async def backtest_clock(self,body):
        from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
        from platforms.data_hub.domain.data_use import DataUse
        snapshots=DatasetSnapshotService(database_url=self.repository.database_url,artifact_store=self.files,query_bars=None,history_reader=None)
        try:_,bars=await snapshots.read_rows(str(body['snapshot']['snapshot_id']),DataUse.BACKTEST)
        finally:await snapshots.close()
        lookup={instant(bar['close_time']):instant(bar['open_time']) for bar in bars}
        known_opens=set(lookup.values())
        opens=[];closes=[];phases=[]
        for point in body['observations']:
            close=instant(point['at'])
            phase=point['phase']
            if phase=='INITIAL' and close in known_opens:opens.append(close)
            elif phase=='CLOSE' and close in lookup:opens.append(lookup[close])
            else:raise ValueError('Backtest valuation time does not match its frozen input')
            closes.append(close);phases.append(phase)
        if not opens or len(body['equity_curve'])!=len(opens) or phases[0]!='INITIAL' or not body['sampling']['initial_equity_anchor']:
            raise ValueError('Backtest initial anchor or valuation sequence is inconsistent')
        return {'opens':opens,'times':closes,'phases':phases}

    async def project(self,grant):
        identifier=grant['payload']['projection_id']
        row=await (await self.repository.pool()).fetchrow('select * from core.analytics_projections where projection_id=$1::uuid and tenant_id=$2::uuid',identifier,LOCAL_TENANT_ID)
        if row is None:raise ValueError('Projection manifest is missing')
        if row['state']=='READY':return True
        body=await self.body(row)
        raw=canonical(body).encode()
        if len(raw)>32*1024**2:raise ValueError('Projection input exceeds its archive budget')
        body_hash=hashlib.sha256(raw).hexdigest()
        if row['artifact_id'] is None:
            artifact=await self.files.put_immutable(raw,tenant_id=LOCAL_TENANT_ID,artifact_id=new_uuid7(),kind='analytics.snapshot',content_type='application/json',retention_class='research-audit')
            artifact=await self.artifacts.register(artifact,metadata={'projection_id':identifier})
            await (await self.repository.pool()).execute('update core.analytics_projections set artifact_id=$2::uuid,body_hash=$3 where projection_id=$1::uuid and artifact_id is null',identifier,artifact.artifact_id,body_hash)
        series=self.series(row['kind'],body)
        clock=await self.backtest_clock(body) if row['kind']=='backtest' else None
        points=[];point_count=0
        now=datetime.now(timezone.utc)
        client=await self.facts._get_client()
        columns=['tenant_id','projection_id','series','ordinal','effective_at','point_hash','payload','ingested_at']
        for name,values in series.items():
            if not isinstance(values,list):raise ValueError('Projection series must be an array')
            for ordinal,point in enumerate(values):
                effective=point.get('open_time') or point.get('observed_at') or point.get('timestamp') if isinstance(point,dict) else None
                if clock is not None and name=='equity_curve':effective=clock['times'][ordinal]
                if isinstance(point,dict) and name=='trades':effective=point.get('execution_at') or point.get('execution_bar') or effective
                points.append([LOCAL_TENANT_ID,identifier,name,ordinal,instant(effective),digest(point),canonical(point),now])
                point_count+=1
                if point_count>1000000:raise ValueError('Projection point budget exceeded')
                if len(points)>=1000:
                    await asyncio.to_thread(client.insert,'research_data.series_points_v2',points,column_names=columns)
                    points=[]
        if points:await asyncio.to_thread(client.insert,'research_data.series_points_v2',points,column_names=columns)
        for name,values in series.items():
            for offset in range(0,len(values),1000):
                restored=await self.read_points(identifier,name,offset,1000)
                if restored!=json.loads(canonical(values[offset:offset+1000])):raise ValueError('ClickHouse projection differs from its archive')
        count_result=await asyncio.to_thread(client.query,'''select series,count() from research_data.series_points_latest_v2
            where tenant_id={tenant:UUID} and projection_id={projection:UUID} group by series''',
            parameters={'tenant':LOCAL_TENANT_ID,'projection':identifier})
        if dict(count_result.result_rows)!={name:len(values) for name,values in series.items() if values}:
            raise ValueError('ClickHouse projection row counts differ')
        await self.project_compatibility(identifier,row['kind'],body,series,aggregate_id=row['aggregate_id'],clock=clock)
        counts={name:len(values) for name,values in series.items()}
        async with (await self.repository.pool()).acquire() as connection,connection.transaction():
            await DispatchRepository.fence(connection,str(grant['dispatch_id']),str(grant['lease_token']))
            await connection.execute("update core.analytics_projections set state='READY',series_counts=$2::jsonb,published_at=clock_timestamp() where projection_id=$1::uuid",identifier,canonical(counts))
            if row['kind']=='backtest':
                report={key:value for key,value in body.items() if key not in ('equity_curve','trades','observations','rejected','decisions')}
                await connection.execute('''update trading.versioned_backtest_runs set result_json=$2::jsonb,series_projection_id=$3::uuid
                    where run_id=$1::uuid and result_hash=$4''',row['aggregate_id'],canonical(report),identifier,decoded(row['source_ref'])['result_hash'])
        return True

    async def project_compatibility(self,identifier,kind,body,series,*,aggregate_id,clock):
        # Domain tables preserve their numeric/query contracts; the v2 series retains exact original JSON and masks.
        from platforms.shared.adapters.analytics_compatibility import compatibility_rows
        client=await self.facts._get_client()
        context={**body,'_projection_run_id':aggregate_id} if kind=='backtest' else body
        if clock is not None:context={**context,'_projection_clock':clock}
        for table,columns,rows in compatibility_rows(identifier,kind,context,series):
            # A monthly/sparse series can cross hundreds of physical partitions.
            # At most 100 rows also bounds distinct partitions under CH's default insert limit.
            for offset in range(0,len(rows),100):
                await asyncio.to_thread(client.insert,table,rows[offset:offset+100],column_names=columns)

    async def close(self):
        await self.repository.close();await self.artifacts.close();await self.facts.close()
