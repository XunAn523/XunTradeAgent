"""Preregister one bounded experiment before any new holdout session exists.

Registration is research metadata. Submission uses the existing durable mining
repository/Outbox/Kafka, never a second scheduler or automatic publication.
"""
from datetime import datetime
import json
from uuid import UUID

from platforms.data_hub.domain.data_use import DataUse
from platforms.factor_hub.application.mining_preparation import prepare_input
from platforms.factor_hub.domain.mining_contracts import SearchConfiguration,MiningRequest,canonical_hash
from platforms.factor_hub.domain.registry import registry_manifest
from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict,decoded
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.shared.kernel.ids import new_uuid7


def prefix_identity(rows):return canonical_hash(list(rows))


def assert_same_frozen_prefix(plan,base,snapshot,rows):
    if base['snapshot_hash']!=plan['base_snapshot_hash'] or prefix_identity(rows[:plan['base_bar_count']])!=plan['base_rows_hash']:
        raise MiningConflict('Frozen input prefix changed; register a new design before its future holdout')
    if len(snapshot['members'])!=1 or snapshot['members'][0]['instrument_id']!=plan['instrument_id'] or snapshot['members'][0]['timeframe']!='1d':
        raise MiningConflict('Research design input scope changed')
    before,after=base['provenance'],snapshot['provenance']
    if before['data_use']['data_profile_id']!=after['data_use']['data_profile_id'] or any(
            before.get(key)!=after.get(key) for key in ('adjustment','price_currency','price_basis','volume_unit','calendar')):
        raise MiningConflict('Research design source or calendar contract changed')


class ResearchDesigns:
    def __init__(self,repository,snapshots):self.repository,self.snapshots=repository,snapshots

    @staticmethod
    def public(row):
        return {'design_id':str(row['design_id']),'plan_hash':row['plan_hash'].strip(),
            'registered_at':row['registered_at'].isoformat(),'base_snapshot_id':str(row['base_snapshot_id']),
            'engine_id':decoded(row['plan'])['configuration']['engine_id'],
            'target_snapshot_id':str(row['target_snapshot_id']) if row['target_snapshot_id'] else None,
            'run_id':str(row['run_id']) if row['run_id'] else None,
            'state':'SUBMITTED' if row['run_id'] else 'ADMITTED' if row['target_snapshot_id'] else 'WAITING_FOR_UNSEEN_HOLDOUT',
            'automatic_publication':False}

    async def register(self,snapshot_id,configuration,key):
        configuration=SearchConfiguration.model_validate(configuration)
        if not 8<=len(key)<=120:raise ValueError('A bounded idempotency key is required')
        if configuration.validation.evaluation_scope!='FORMAL_RESEARCH':raise ValueError('Preregistration requires the unchanged formal protocol')
        budget=configuration.budget
        if budget.max_attempts>64 or budget.max_seconds>120 or budget.max_memory_mb>2048:
            raise ValueError('Design budget exceeds 64 attempts / 120 seconds / 2048 MiB')
        snapshot,rows=await self.snapshots.read_rows(str(snapshot_id),DataUse.FACTOR)
        if len(snapshot['members'])!=1 or snapshot['members'][0]['timeframe']!='1d' or not 200<=len(rows)<=10000:
            raise ValueError('Register one bounded daily historical prefix')
        plan={'version':'preregistered-research-v1','configuration':configuration.canonical(),
            'registries':registry_manifest(configuration.engine_id),'base_snapshot_hash':snapshot['snapshot_hash'],
            'base_rows_hash':prefix_identity(rows),'base_bar_count':len(rows),
            'instrument_id':snapshot['members'][0]['instrument_id']}
        pool=await self.repository.pool()
        async with pool.acquire() as connection:
            async with connection.transaction():
                await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','research-design:'+LOCAL_TENANT_ID+key)
                wanted=[str(ref.factor_id)+':'+str(ref.revision) for ref in configuration.combination.factors] if configuration.combination else None
                plan['references']=await self.repository.reference_manifest_in(connection,plan['instrument_id'],wanted)
                previous=await connection.fetchrow('select * from factor.research_designs where tenant_id=$1::uuid and idempotency_key=$2',LOCAL_TENANT_ID,key)
                if previous:
                    if previous['plan_hash'].strip()!=canonical_hash(plan):raise MiningConflict('Research design idempotency key changed')
                    return self.public(previous)
                now=await connection.fetchval('select clock_timestamp()')
                if any(datetime.fromisoformat(row['close_time'])>now for row in rows):raise ValueError('Historical prefix contains future bars')
                if wanted:
                    for reference in plan['references']:
                        end=await connection.fetchval('''select ds.end_at from factor.factor_revisions fr join market.dataset_snapshots ds
                            on ds.snapshot_id=fr.dataset_snapshot_id where fr.factor_id=$1::uuid and fr.revision=$2''',reference['factor_id'],reference['revision'])
                        if end>=datetime.fromisoformat(snapshot['start_at']):raise MiningConflict('Fixed component studies must precede the registered combination input')
                row=await connection.fetchrow('''insert into factor.research_designs
                    (design_id,tenant_id,idempotency_key,plan_hash,plan,base_snapshot_id,registered_at)
                    values($1::uuid,$2::uuid,$3,$4,$5::jsonb,$6::uuid,$7) returning *''',
                    new_uuid7(),LOCAL_TENANT_ID,key,canonical_hash(plan),json.dumps(plan),str(snapshot_id),now)
                return self.public(row)

    async def status(self,design_id):
        pool=await self.repository.pool()
        row=await pool.fetchrow('select * from factor.research_designs where design_id=$1::uuid and tenant_id=$2::uuid',str(UUID(design_id)),LOCAL_TENANT_ID)
        if row is None:raise MiningConflict('Unknown research design')
        return self.public(row)

    async def submit(self,design_id,snapshot_id):
        design_id=str(UUID(design_id));snapshot_id=str(UUID(snapshot_id));pool=await self.repository.pool()
        # A durable admission is committed before creating the mining run. A
        # crash in between resumes the same snapshot and deterministic run key.
        async with pool.acquire() as connection:
            async with connection.transaction():
                row=await connection.fetchrow('select * from factor.research_designs where design_id=$1::uuid and tenant_id=$2::uuid for update',design_id,LOCAL_TENANT_ID)
                if row is None:raise MiningConflict('Unknown research design')
                if row['target_snapshot_id'] and str(row['target_snapshot_id'])!=snapshot_id:raise MiningConflict('One design admits one immutable input')
                if row['run_id']:return self.public(row)
                plan=decoded(row['plan'])
                config=SearchConfiguration.model_validate(plan['configuration'])
                if registry_manifest(config.engine_id)!=plan['registries']:raise MiningConflict('Registered engine implementation changed')
                request=MiningRequest(**config.canonical(),snapshot_id=snapshot_id,research_series_id='design:'+design_id)
                prepared=await prepare_input(request,snapshots=self.snapshots,connection=connection)
                base,base_rows=await self.snapshots.read_rows(str(row['base_snapshot_id']),DataUse.FACTOR)
                if prefix_identity(base_rows)!=plan['base_rows_hash']:raise MiningConflict('Registered base artifact changed')
                assert_same_frozen_prefix(plan,base,prepared['snapshot'],prepared['bars'])
                preflight=prepared['preflight'];segment=preflight['segments'].get('holdout',{})
                start=datetime.fromisoformat(segment['start']) if segment.get('start') else None
                if prepared['state']!='READY' or start is None or start<=row['registered_at']:
                    return {**self.public(row),'state':'WAITING_FOR_UNSEEN_HOLDOUT',
                        'reason_codes':sorted(set(preflight['reasons']+(['HOLDOUT_NOT_AFTER_REGISTRATION'] if start is None or start<=row['registered_at'] else [])))}
                end=datetime.fromisoformat(prepared['bars'][-1]['close_time'])
                if end>await connection.fetchval('select clock_timestamp()'):raise MiningConflict('Input contains future market closes')
                own_run=await connection.fetchval('select run_id from factor.mining_runs where tenant_id=$1::uuid and idempotency_key=$2 and request_hash=$3',
                    LOCAL_TENANT_ID,'research-design:'+design_id,request.request_hash())
                await connection.execute('select pg_advisory_xact_lock(hashtextextended($1,0))','research-holdout:'+LOCAL_TENANT_ID+plan['instrument_id'])
                seen=await connection.fetchval('''select exists(select 1 from factor.holdout_accesses
                    where tenant_id=$1::uuid and instrument_id=$2 and timeframe='1d' and state in ('GRANTED','READ') and start_at<$4 and end_at>$3
                    and run_id is distinct from $5::uuid) or exists(select 1 from factor.research_designs
                    where tenant_id=$1::uuid and plan->>'instrument_id'=$2 and design_id<>$6::uuid and holdout_start<$4 and holdout_end>$3)''',
                    LOCAL_TENANT_ID,plan['instrument_id'],start,end,str(own_run) if own_run else None,design_id)
                if seen:raise MiningConflict('Holdout was exposed or reserved by another registered design')
                if not row['target_snapshot_id']:
                    await connection.execute('''update factor.research_designs set target_snapshot_id=$2::uuid,request_hash=$3,holdout_start=$4,holdout_end=$5
                        where design_id=$1::uuid''',design_id,snapshot_id,request.request_hash(),start,end)
        run=await self.repository.create(request,'research-design:'+design_id,expected_references=plan['references'])
        await pool.execute('update factor.research_designs set run_id=$2::uuid where design_id=$1::uuid and tenant_id=$3::uuid',design_id,run['run_id'],LOCAL_TENANT_ID)
        return await self.status(design_id)
