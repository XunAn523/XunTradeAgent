"""Controlled historical financial prerequisites, not research or elapsed-time proof.

The qualification is an explicit SQL fixture to isolate the shared ledger. Real
qualification/PG/Kafka/CH admission is tested separately. No system clock moves.
"""
import json
from datetime import timedelta
from types import SimpleNamespace

from platforms.factor_hub.domain.mining_contracts import canonical_hash
from platforms.shared.kernel.ids import new_uuid7
from platforms.shared.adapters.postgres.outbox_repository import LOCAL_TENANT_ID
from platforms.workflow_hub.adapters.repository import WorkflowRepository
from platforms.workflow_hub.domain.contracts import WorkflowRequest
from platforms.workflow_hub.domain.paper_admission import PAPER_TARGET_POLICY
from platforms.trading_hub.domain.execution_contracts import ExecutionConfig


async def financial_account(f1_fixture,*,numeric_bundle=False,key='controlled-financial-prerequisite',clock_evidence='CONTROLLED_HISTORICAL_FIXTURE'):
    repo=WorkflowRepository(f1_fixture.snapshots._database_url);pool=await repo.pool()
    run=await repo.create(WorkflowRequest(instrument_id=f1_fixture.bars[0].instrument_id,snapshot_id=f1_fixture.snapshot['snapshot_id'],mode='synthetic_paper'),key)
    projection,result,combination,bundle,qualification,account,binding=[new_uuid7() for _ in range(7)]
    marker={'fixture':'CONTROLLED_FINANCIAL_PREREQUISITE_NOT_RESEARCH_OR_WALL_CLOCK_ACCEPTANCE'}
    config=ExecutionConfig().model_dump(mode='json');bundle_body={**marker,'execution':config}
    if numeric_bundle:
        from platforms.workflow_hub.domain.role_factors import ROLES,compile_factor,RISK
        from platforms.workflow_hub.domain.combinations import VERSION
        candidates=[];roles={}
        # Frozen compiled IR exercises the real consumer calculation; qualification
        # and fitted constants remain explicit controlled financial prerequisites.
        for role in ROLES:
            ir=compile_factor('ctx.close');checksum=canonical_hash({'role':role,'ir':ir})
            mapping={'mean':10000. if role=='EXIT' else 0.,'scale':1.,'direction':1}
            candidates.append({'role':role,'formula':'ctx.close','ir':ir,'candidate_hash':checksum,'mapping':mapping})
            roles[role]=[{'candidate_hash':checksum,'ir_hash':canonical_hash(ir),'mapping':mapping,'weight':1.}]
        descriptor={'version':VERSION,'roles':roles,'risk':RISK}
        bundle_body.update(candidates=candidates,combination={'descriptor':descriptor,'combination_hash':canonical_hash(descriptor)})
    bundle_hash=canonical_hash(bundle_body)
    seed=f1_fixture.bars[-1];effective=seed.close_time+timedelta(seconds=1)
    body={'version':'workflow-paper-binding-v1','policy':PAPER_TARGET_POLICY,'bundle_hash':bundle_hash,
        'execution_config':config,'source_proof':f1_fixture.snapshot['provenance'],'clock_evidence':clock_evidence}
    async with pool.acquire() as c,c.transaction():
        await c.execute("update workflow.runs set stage='PAPER_RUNNING',state='OBSERVING' where run_id=$1::uuid",run['run_id'])
        await c.execute("insert into core.analytics_projections(projection_id,tenant_id,kind,aggregate_id,source_identity,source_ref,state,series_counts) values($1::uuid,$2::uuid,'controlled-prerequisite',$3,$4,$5::jsonb,'READY','{}')",projection,LOCAL_TENANT_ID,result,canonical_hash(marker),json.dumps(marker))
        await c.execute('''insert into workflow.research_results(result_id,run_id,generation,kind,metadata,metadata_hash,result_hash,projection_id)
            values($1::uuid,$2::uuid,0,'CONTROLLED_FINANCIAL_PREREQUISITE',$3::jsonb,$4,$5,$6::uuid)''',result,run['run_id'],json.dumps(marker),canonical_hash(marker),canonical_hash({**marker,'series':{}}),projection)
        await c.execute('''insert into workflow.combination_sets(set_id,run_id,generation,role_result_id,body,body_hash)
            values($1::uuid,$2::uuid,0,$3::uuid,$4::jsonb,$5)''',combination,run['run_id'],result,json.dumps(marker),canonical_hash(marker))
        await c.execute('''insert into workflow.strategy_bundles(bundle_id,run_id,generation,combination_set_id,bundle_hash,body)
            values($1::uuid,$2::uuid,0,$3::uuid,$4,$5::jsonb)''',bundle,run['run_id'],combination,bundle_hash,json.dumps(bundle_body))
        await c.execute('''insert into workflow.bundle_qualifications(qualification_id,run_id,bundle_id,independent_result_id,independent_result_hash,
            passed,scope,valid_from,valid_to) values($1::uuid,$2::uuid,$3::uuid,$4::uuid,$5,true,'SYNTHETIC_PAPER_ONLY',$6,clock_timestamp()+interval '7 days')''',
            qualification,run['run_id'],bundle,result,canonical_hash({**marker,'series':{}}),seed.close_time-timedelta(days=1))
        await c.execute('''insert into trading.accounts(account_id,tenant_id,principal_id,broker_id,account_label,base_currency,state)
            values($1::uuid,$2::uuid,'00000000-0000-0000-0000-000000000002','paper_simulator',$3,'CNY','ACTIVE')''',account,LOCAL_TENANT_ID,
            'CONTROLLED_FINANCIAL_FIXTURE' if key=='controlled-financial-prerequisite' else 'CONTROLLED_FINANCIAL_FIXTURE:'+key)
        await c.execute("insert into trading.account_balances(account_id,currency,available_cash,reserved_cash) values($1::uuid,'CNY',1000000,0)",account)
        await c.execute("insert into trading.cash_ledger_entries(entry_id,account_id,currency,entry_type,amount,reference_type,reference_id,occurred_at) values($1::uuid,$2::uuid,'CNY','OPENING_BALANCE',1000000,'ACCOUNT_OPENING',$3,$4)",new_uuid7(),account,account,effective)
        await c.execute("insert into trading.paper_execution_profiles(account_id,revision,rules,state) values($1::uuid,1,$2::jsonb,'ACTIVE')",account,json.dumps(config))
        await c.execute('''insert into workflow.paper_bindings(binding_id,run_id,qualification_id,bundle_id,account_id,seed_snapshot_id,seed_snapshot_hash,
            provider_id,instrument_id,timeframe,body,body_hash,effective_from,created_at) values($1::uuid,$2::uuid,$3::uuid,$4::uuid,$5::uuid,$6::uuid,$7,
            'parquet_replay',$8,'1d',$9::jsonb,$10,$11,$11)''',binding,run['run_id'],qualification,bundle,account,f1_fixture.snapshot['snapshot_id'],f1_fixture.snapshot['snapshot_hash'],
            seed.instrument_id,json.dumps(body),canonical_hash(body),effective)
    return SimpleNamespace(repo=repo,run_id=run['run_id'],binding_id=binding,account_id=account,body=body,configuration=ExecutionConfig(),bars=list(f1_fixture.bars))


async def accept_target(f,fixture,bar,exposure,*,accepted_at=None,recorded_at=None):
    from decimal import Decimal
    from platforms.data_hub.application.snapshot_service import SnapshotRequest
    from platforms.data_hub.ports.history_reader import HistoryRead
    from platforms.trading_hub.domain.models import QuoteSnapshot
    from platforms.trading_hub.domain.execution_contracts import execution_hash
    if bar!=f.bars[-1]:raise ValueError('Controlled target must end its fixed input')
    bars=tuple(f.bars);history=HistoryRead(bars,{row.open_time.isoformat():row.revision for row in bars},{'AVAILABLE':len(bars)},'CONTROLLED_FINANCIAL_INPUT')
    snapshot=await fixture.snapshots.create(SnapshotRequest('parquet_replay',bar.instrument_id,bar.timeframe,min_bars=len(bars),max_bars=len(bars)),idempotency_key='financial-target:'+bar.open_time.isoformat(),frozen_history=history)
    quote=QuoteSnapshot('parquet_replay',bar.instrument_id,bar.timeframe,bar.close,bar.close_time,execution_hash(bar.to_dict()))
    stop,profit=bar.close*Decimal('.975'),bar.close*Decimal('1.045')
    body={'version':'workflow-paper-target-v1','bundle_hash':f.body['bundle_hash'],'snapshot_hash':snapshot['snapshot_hash'],
        'quote':quote.to_dict(),'evidence':'CONTROLLED_HISTORICAL_FIXTURE'}
    identifier=new_uuid7();accepted=accepted_at or bar.close_time+timedelta(seconds=30)
    await (await f.repo.pool()).execute('''insert into workflow.paper_targets(target_id,binding_id,snapshot_id,decision_open,decision_close,decision_revision,
        decision_bar_hash,target_exposure,stop_loss_price,take_profit_price,body,body_hash,accepted_at,recorded_at)
        values($1::uuid,$2::uuid,$3::uuid,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,$12,$13,$14)''',identifier,f.binding_id,snapshot['snapshot_id'],
        bar.open_time,bar.close_time,bar.revision,quote.source_hash,Decimal(str(exposure)),stop,profit,json.dumps(body),canonical_hash(body),accepted,recorded_at or accepted)
    return {'target_id':identifier,'quote':quote,'stop_loss_price':stop,'take_profit_price':profit,'target_exposure':Decimal(str(exposure))}
