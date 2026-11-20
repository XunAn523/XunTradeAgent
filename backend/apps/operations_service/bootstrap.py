"""Mode-aware bounded probes and durable worker/queue observations."""
import asyncio
from copy import deepcopy
from datetime import datetime,timezone
import os
import time

from apps.market_gateway.config import MarketGatewaySettings
from apps.mvp_service.config import MvpResearchSettings
from platforms.shared.adapters.postgres.runtime_status_repository import RuntimeStatusRepository
from platforms.shared.adapters.postgres.consumer_replay_repository import PostgresConsumerReplayRepository
from platforms.shared.kernel.errors import DataHubError
from platforms.shared.runtime.worker_heartbeat import COMPONENTS
from platforms.shared.runtime.stack import StackSettings
from platforms.shared.adapters.cache import RedisJsonCache


class RuntimeNotEnabled(DataHubError):
    code='RUNTIME_NOT_ENABLED'
    status_code=503


class RuntimeSchemaMissing(RuntimeError):
    pass


class RuntimeOperations:
    def __init__(self,market=None,research=None,*,probes=None,cache_seconds=2):
        self.market=market or MarketGatewaySettings.from_environment()
        self.research=research or MvpResearchSettings.from_environment()
        self.stack=StackSettings.from_environment()
        from apps.workflow_service.bootstrap import enabled
        self.workflow=enabled()
        from apps.workflow_service.bootstrap import model_enabled
        self.workflow_model=model_enabled()
        from apps.workflow_service.bootstrap import paper_enabled
        self.workflow_paper=paper_enabled()
        from apps.pa_service.bootstrap import enabled as pa_enabled
        self.pa_workflow=pa_enabled()
        self.consumer_name=os.getenv('PAPER_MATCHING_GROUP_ID','xuntradeagent-paper-matching-v1')
        self.paper=(self.stack.execution_mode=='paper' if self.stack.unified
                    else os.getenv('TRADING_STATE_BACKEND','memory').casefold()=='postgres')
        self.routing=self.flag('PAPER_STRATEGY_ROUTING_ENABLED')
        self.events=self.paper or self.routing or self.market.market_ingestion_backend=='postgres' or self.flag('EVENT_PUBLISHING_ENABLED')
        self.research_enabled=self.research.backend=='postgres'
        self.mining=self.research_enabled and self.flag('FACTOR_MINING_ENABLED')
        self.replay_enabled=self.paper and self.flag('CONSUMER_REPLAY_ENABLED')
        self.pg=bool(self.research.database_url) or self.events or self.research_enabled or any(os.getenv(key,'').casefold()=='postgres' for key in
            ('CATALOG_BACKEND','WATCHLIST_BACKEND','MARKET_INGESTION_BACKEND','AGENT_RUN_BACKEND','TRADING_STATE_BACKEND','STRATEGY_STATE_BACKEND','MVP_RESEARCH_BACKEND'))
        self.required={'postgres':self.pg,'redis':self.market.cache_backend=='redis',
            'clickhouse':self.paper or self.routing or self.market.market_fact_store=='clickhouse' or self.market.market_ingestion_backend=='postgres',
            'kafka':self.events,'flink':self.market.market_ingestion_backend=='postgres','artifacts':self.pg}
        self.repository=RuntimeStatusRepository(self.research.database_url,self.consumer_name) if self.pg else None
        self.replays=PostgresConsumerReplayRepository(self.research.database_url,consumer_name=self.consumer_name) if self.pg else None
        self.probes=probes or {'postgres':self._postgres,'redis':self._redis,'clickhouse':self._clickhouse,
            'kafka':self._kafka,'flink':self._flink,'artifacts':self._artifacts}
        self.cache_seconds=cache_seconds
        self._lock=asyncio.Lock();self._cached=None;self._cached_at=0
        self._status_cache=RedisJsonCache.configured('runtime-status')
        self._collection_cache=RedisJsonCache.configured('collection-observation-v1')

    @staticmethod
    def flag(name):
        value=os.getenv(name,'0').casefold()
        if value not in {'0','1','true','false'}:
            raise ValueError(name+' must be 0 or 1')
        return value in {'1','true'}

    def recovery(self):
        if self.replays is None or not self.research.database_url:
            raise RuntimeNotEnabled('Persistent operations require configured PostgreSQL')
        return self.replays

    async def _probe(self,name):
        if not self.required[name]:
            return {'dependency':name,'required':False,'state':'NOT_REQUIRED','latency_ms':None,'error_class':None}
        start=time.perf_counter()
        observation=None
        try:
            async with asyncio.timeout(2.5):
                observation=await self.probes[name]()
            state,error='UP',None
        except Exception as problem:
            state,error='UNAVAILABLE',type(problem).__name__
        result={'dependency':name,'required':True,'state':state,'error_class':error,'latency_ms':round((time.perf_counter()-start)*1000,1)}
        if name=='kafka':result['streams']=observation if state=='UP' and isinstance(observation,list) else None
        if name=='flink':result['job']=observation if state=='UP' and isinstance(observation,dict) else None
        return result

    async def status(self):
        async with self._lock:
            identity={'contract':'runtime-status-compatible-v4','database':self.research.database_url,'consumer':self.consumer_name,'required':self.required,
                      'paper':self.paper,'routing':self.routing,'mining':self.mining,'replay':self.replay_enabled,'workflow':self.workflow,'workflow_model':self.workflow_model,'workflow_paper':self.workflow_paper,'pa_workflow':self.pa_workflow}
            if self._status_cache is not None and self.cache_seconds>0:
                cached=await self._status_cache.get(identity)
                if cached is not None:return cached
            elif self._cached is not None and time.monotonic()-self._cached_at<self.cache_seconds:
                return deepcopy(self._cached)
            dependencies=await asyncio.gather(*(self._probe(name) for name in self.required))
            statistics=None
            if self.repository and next(row for row in dependencies if row['dependency']=='postgres')['state']=='UP':
                try:
                    async with asyncio.timeout(2.5):
                        statistics=await self.repository.snapshot()
                except Exception as error:
                    pg=next(row for row in dependencies if row['dependency']=='postgres')
                    pg.update(state='UNAVAILABLE',error_class=type(error).__name__)
            required_workers={'outbox-publisher':self.events,'paper-matching':self.paper or self.routing,'consumer-replay':self.replay_enabled,
                'factor-mining':self.mining,'versioned-backtest':self.research_enabled}
            required_workers.update({name:self.stack.unified for name in ('market-collector','agent-analysis','analytics-projection','dispatch-recovery')})
            required_workers['quant-workflow']=self.workflow
            required_workers['factor-proposal']=self.workflow_model
            required_workers['pa-workflow']=self.pa_workflow
            if statistics and statistics['replays']['queued']+statistics['replays']['running']:
                required_workers['consumer-replay']=True
            workers=[]
            for component in sorted(COMPONENTS):
                scope=self.consumer_name if component in {'paper-matching','consumer-replay'} else ''
                row=next((item for item in statistics['workers'] if item['component']==component and item['scope_name']==scope),None) if statistics else None
                fresh=bool(row and row['fresh_ready'])
                mismatch=bool(fresh and component in {'paper-matching','consumer-replay'} and
                    ((row['fresh_routing_ready']!=row['fresh_ready'] if self.routing else row['fresh_routing_ready']!=0)
                     or (row.get('fresh_bundle_routing_ready',0)!=row['fresh_ready'] if self.workflow_paper else row.get('fresh_bundle_routing_ready',0)!=0)))
                range_mismatch=bool(fresh and self.workflow and ((component=='market-collector'
                    and row.get('fresh_range_delivery_ready',0)!=row['fresh_ready']) or (component=='dispatch-recovery'
                    and row.get('fresh_range_windows_ready',0)!=row['fresh_ready'])))
                pa_mismatch=bool(fresh and self.pa_workflow and component in {'pa-workflow','dispatch-recovery'} and row.get('fresh_pa_lifecycle_ready',0)!=row['fresh_ready'])
                management_mismatch=bool(fresh and self.pa_workflow and component in {'pa-workflow','dispatch-recovery'} and row.get('fresh_pa_management_ready',0)!=row['fresh_ready'])
                mismatch=mismatch or range_mismatch or pa_mismatch or management_mismatch
                if mismatch:fresh=False
                state='READY' if fresh else ('STALE' if row['age_seconds']>20 else row['latest_state']) if row else 'UNKNOWN' if self.pg and statistics is None else 'MISSING'
                if mismatch:state='CONFIGURATION_MISMATCH'
                if not required_workers[component] and not row:
                    state='NOT_REQUIRED'
                workers.append({'component':component,'required':required_workers[component],'state':state,
                    'fresh_instances':row['fresh_instances'] if row else None if self.pg and statistics is None else 0,'last_seen_at':row['last_seen_at'] if row else None,
                    'age_seconds':row['age_seconds'] if row else None,'error_class':'PALifecycleConfigurationMismatch' if pa_mismatch else 'PAManagementConfigurationMismatch' if management_mismatch else 'DataRangeConfigurationMismatch' if range_mismatch else 'PaperRoutingConfigurationMismatch' if mismatch else row['error_class'] if row else None})
            ready=all(not item['required'] or item['state']=='UP' for item in dependencies) and all(not item['required'] or item['state']=='READY' for item in workers)
            result={'status':'ready' if ready else 'not_ready','mode':'PAPER' if self.paper else 'RESEARCH' if self.research_enabled else 'PERSISTENT' if self.pg else 'LOCAL_DEMO',
                'checked_at':statistics['checked_at'] if statistics else datetime.now(timezone.utc).isoformat(),
                'dependencies':dependencies,'workers':workers,'queues':{key:statistics[key] if statistics else None for key in ('outbox','consumption','replays','strategies')},
                'streams':next(row for row in dependencies if row['dependency']=='kafka').get('streams')}
            if self.stack.unified and self.repository:
                # v1 clients render every queues value as a flat scalar dictionary.
                result['task_streams']=[row for row in result['streams'] or [] if row['component'] not in {'flink-normalizer','paper-matching'}] if result['streams'] is not None else None
                result['streams']=[row for row in result['streams'] or [] if row['component'] in {'flink-normalizer','paper-matching'}] if result['streams'] is not None else None
                try:result['dispatch']=await self.repository.dispatch_snapshot()
                except Exception:result['dispatch']=None;result['status']='not_ready'
            if self._status_cache is not None and self.cache_seconds>0:await self._status_cache.set(identity,result,self.cache_seconds)
            elif self._status_cache is None and self.cache_seconds>0:self._cached,self._cached_at=result,time.monotonic()
            return deepcopy(result)

    async def _postgres(self):
        if self.routing and (not self.paper or not self.research_enabled or os.getenv('STRATEGY_STATE_BACKEND',self.research.backend).casefold()!='postgres'):
            raise RuntimeNotEnabled('Automatic Paper routing requires PostgreSQL strategy, research and trading backends')
        if not self.research.database_url:
            raise RuntimeNotEnabled('PostgreSQL is required by the selected mode')
        import asyncpg
        connection=await asyncpg.connect(self.research.database_url,timeout=1,command_timeout=1)
        try:
            if not await connection.fetchval("""select bool_and(to_regclass(name) is not null) from unnest(
                array['core.worker_heartbeats','strategy.paper_execution_bindings','strategy.paper_route_commands','strategy.paper_signal_runs','trading.paper_fill_observations']) name"""):
                raise RuntimeSchemaMissing('Apply the current runtime migrations')
            await connection.fetchval('select 1')
            if self.stack.unified and not await connection.fetchval("select to_regclass('core.dispatch_tasks') is not null and to_regclass('core.analytics_projections') is not null and to_regclass('core.dispatch_attempts') is not null and to_regclass('core.collection_redrives') is not null"):
                raise RuntimeSchemaMissing('Apply unified runtime migrations')
            if self.market.market_ingestion_backend=='postgres' and not await connection.fetchval("select to_regclass('market.ingestion_batch_events') is not null"):
                raise RuntimeSchemaMissing('Apply source batch lineage migrations')
            if self.workflow and not await connection.fetchval("""select bool_and(to_regclass(name) is not null) from unnest(
                array['workflow.runs','workflow.data_requirements','workflow.study_designs','workflow.model_grants','workflow.model_campaigns','workflow.campaign_members',
                'workflow.research_results','workflow.strategy_bundles','workflow.refinement_plans','workflow.bundle_qualifications',
                'market.synthetic_streams','market.range_deliveries','market.range_captures','market.range_consumers',
                'workflow.runtime_feedback_plans','workflow.runtime_successors','workflow.future_inputs']) name"""):
                raise RuntimeSchemaMissing('Apply Workflow A migrations')
            if self.workflow and not await connection.fetchval("""select exists(select 1 from information_schema.columns
                where table_schema='market' and table_name='range_deliveries' and column_name='last_request_dispatch_id')"""):
                raise RuntimeSchemaMissing('Apply range recovery migrations')
            if self.pa_workflow and not await connection.fetchval("""select bool_and(to_regclass(name) is not null) from unnest(
                    array['pa.data_requests','pa.account_bindings','pa.runs','pa.plan_versions','pa.approvals','pa.model_authorizations','pa.model_calls','pa.stage_results','pa.executions','pa.reconciliations','pa.controls','pa.provisioning','pa.order_commands','pa.order_command_results','pa.expiry_requests','pa.plan_terminations','pa.management_requests','pa.management_decisions','pa.management_commands','pa.activity_extensions','pa.policy_expiries']) name"""):
                raise RuntimeSchemaMissing('Apply Workflow B migrations')
            if self.workflow_paper and not await connection.fetchval("""select to_regclass('workflow.paper_bindings') is not null
                    and to_regclass('workflow.paper_executions') is not null and to_regclass('workflow.paper_sessions') is not null
                    and to_regclass('workflow.paper_binding_commands') is not null
                    and to_regclass('workflow.paper_version_lineages') is not null and to_regclass('workflow.paper_version_commands') is not null
                    and exists(select 1 from information_schema.columns where table_schema='workflow' and table_name='paper_targets' and column_name='recorded_at')"""):
                raise RuntimeSchemaMissing('Apply Workflow A Paper migrations')
        finally:
            await connection.close()

    async def collection_health(self):
        if not self.stack.unified or self.repository is None:raise RuntimeNotEnabled('Unified collection observations are not enabled')
        identity={'database':self.research.database_url,'facts':self.market.clickhouse_url,'facts_user':self.market.clickhouse_user,'contract':'collection-health-v1'}
        cached=await self._collection_cache.get(identity)
        if cached is not None:return cached
        from apps.operations_service.collection_observation import collection_health
        value=await collection_health(self.repository,self.market)
        await self._collection_cache.set(identity,value,5)
        return value

    async def _redis(self):
        from redis.asyncio import Redis
        targets=[(self.market.redis_url,'allkeys-lfu')]
        if self.stack.unified:targets.append((os.environ['REDIS_COORDINATION_URL'],'noeviction'))
        for url,policy in targets:
            client=Redis.from_url(url,socket_connect_timeout=1,socket_timeout=1,retry_on_timeout=False)
            try:
                await client.ping()
                if self.stack.unified:
                    memory=await client.info('memory')
                    if not memory.get('maxmemory',0) or memory.get('maxmemory_policy')!=policy:
                        raise RuntimeError('Redis role or memory policy differs from unified configuration')
            finally:await client.aclose()

    async def _kafka(self):
        from apps.operations_service.kafka_observation import observe_kafka
        groups=[]
        if self.paper or self.routing:groups.append(('paper-matching',self.consumer_name,'market.bar.closed.v1'))
        if self.market.market_ingestion_backend=='postgres':
            groups.append(('flink-normalizer',os.getenv('FLINK_NORMALIZER_GROUP_ID','xuntrade-flink-normalize-bars-v2'),'market.raw.normalized.v1'))
        topics=('market.raw.rejected.v1',) if self.market.market_ingestion_backend=='postgres' else ()
        if self.stack.unified:
            from platforms.shared.kernel.dispatch import dispatch_topics,CONTRACTS,PRESERVED_EVENT_TOPICS
            topics=tuple(set(topics+dispatch_topics()+PRESERVED_EVENT_TOPICS))
            for kind,contract in CONTRACTS.items():
                if kind=='replay' and not self.paper:continue
                for topic in (contract.topic,contract.retry_topic):
                    groups.append((contract.component,'xuntrade-unified-'+contract.component+'-v1',topic))
        return await observe_kafka(os.getenv('KAFKA_BOOTSTRAP_SERVERS','localhost:9094'),groups,required_topics=topics)

    async def _flink(self):
        from apps.operations_service.flink_observation import observe_flink
        return await observe_flink(self.market.flink_rest_url)

    async def _clickhouse(self):
        from platforms.data_hub.adapters.clickhouse.market_fact_store import ClickHouseMarketFactStore
        store=ClickHouseMarketFactStore(self.market.clickhouse_url,self.market.clickhouse_user,self.market.clickhouse_password,
            connect_timeout=1,read_timeout=1,query_retries=0)
        client=None
        try:
            client=await store._get_client()
            value=await asyncio.to_thread(client.command,'SELECT 1')
            if str(value).strip()!='1':
                raise RuntimeError('Unexpected fact-store probe')
            if self.stack.unified:
                exists=await asyncio.to_thread(client.command,"EXISTS TABLE research_data.series_points_latest_v2")
                if str(exists).strip()!='1':raise RuntimeSchemaMissing('Apply ClickHouse projection migrations')
        finally:
            await store.close()

    async def _artifacts(self):
        if self.research.artifact_store=='filesystem':
            path=self.research.artifact_local_dir
            if not path.is_dir() or not os.access(path,os.R_OK|os.W_OK):
                raise RuntimeError('Artifact directory is unavailable')
        elif self.research.artifact_store=='s3':
            def check():
                import boto3
                from botocore.config import Config
                if not self.research.s3_access_key or not self.research.s3_secret_key:
                    raise RuntimeError('Artifact credentials are not configured')
                client=boto3.client('s3',endpoint_url=self.research.s3_endpoint_url,aws_access_key_id=self.research.s3_access_key,
                    aws_secret_access_key=self.research.s3_secret_key,config=Config(connect_timeout=1,read_timeout=1,retries={'max_attempts':0}))
                try:
                    client.head_bucket(Bucket=self.research.s3_bucket)
                finally:
                    client.close()
            await asyncio.to_thread(check)
        else:
            raise RuntimeError('Unknown artifact mode')

    async def close(self):
        if self._status_cache is not None:await self._status_cache.close()
        if self._collection_cache is not None:await self._collection_cache.close()
        if self.repository: await self.repository.close()
        if self.replays: await self.replays.close()
