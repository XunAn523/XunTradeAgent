import asyncio
from contextlib import suppress
import json
from uuid import uuid4

import httpx
import pytest
import pytest_asyncio

from apps.api.src.main import create_app
from apps.api.tests.test_user_strategy_authoring_api import _source
from platforms.data_hub.domain.data_use import DataUseDeniedError
from platforms.strategy_hub.application.authoring_service import PostgresUserStrategyAuthoringService
from platforms.trading_hub.application.paper_strategy_bindings import PaperStrategyBindings,PaperBindingConflict,PaperRoutingDisabled
from tests.integration.test_factor_library import mined


def source_for(fixture):
    return _source().replace('EQUITY:SSE:600519',fixture.bars[0].instrument_id).replace('development-profile',fixture.snapshot['provenance']['data_use']['data_profile_id'])


async def publish(authoring,source):
    strategy_id=(await authoring.create('controlled Paper binding '+uuid4().hex[:8]))['strategy_id']
    await authoring.save_draft(strategy_id,source)
    await authoring.validate(strategy_id)
    await authoring.publish(strategy_id)
    return strategy_id


@pytest_asyncio.fixture
async def bindings(fresh_database_url,f1_fixture):
    from types import SimpleNamespace
    import asyncpg
    authoring=PostgresUserStrategyAuthoringService(fresh_database_url)
    service=PaperStrategyBindings(fresh_database_url,authoring=authoring,snapshots=f1_fixture.snapshots,enabled=True)
    connection=await asyncpg.connect(fresh_database_url)
    strategy_id=await publish(authoring,source_for(f1_fixture))
    try:
        yield SimpleNamespace(service=service,authoring=authoring,connection=connection,strategy_id=strategy_id,
            seed=f1_fixture.snapshot['snapshot_id'],source=source_for(f1_fixture))
    finally:
        await service.close();await authoring.close();await connection.close()


@pytest.mark.integration
async def test_explicit_binding_is_concurrent_immutable_and_does_not_submit_orders(bindings):
    b=bindings
    await b.authoring.set_binding(b.strategy_id,1,'PAPER','paper_local','paper_default',{'valid':True},'VALID')
    assert await b.connection.fetchval('select count(*) from strategy.paper_execution_bindings')==0
    receipts=await asyncio.gather(*(b.service.enable(b.strategy_id,1,b.seed,key='same-activation-command') for _ in range(10)))
    assert all(row==receipts[0] for row in receipts)
    first=receipts[0]['binding']
    assert first['state']=='ACTIVE' and first['seed_snapshot_id']==b.seed
    assert await b.connection.fetchval('select count(*) from strategy.paper_route_commands')==1
    assert await b.connection.fetchval('select count(*) from trading.order_intents')==0
    with pytest.raises(PaperBindingConflict,match='different parameters'):
        await b.service.enable(b.strategy_id,1,str(uuid4()),key='same-activation-command')
    b.service.enabled=False
    paused=await b.service.set_state(first['binding_id'],'PAUSED',key='explicit-pause-command')
    assert paused['binding']['state']=='PAUSED'
    await b.connection.execute("update market.data_profiles set allow_paper=false where provider_id='parquet_replay'")
    # Unknown acknowledgements resolve to the immutable receipt even after a pause/revocation.
    assert await b.service.enable(b.strategy_id,1,b.seed,key='same-activation-command')==receipts[0]
    assert (await b.service.list())['bindings'][0]['state']=='PAUSED'
    with pytest.raises(PaperRoutingDisabled):
        await b.service.enable(b.strategy_id,1,b.seed,key='different-disabled-command')


@pytest.mark.integration
async def test_new_revision_does_not_replace_fixed_binding_and_resume_sets_new_activation_cursor(bindings):
    b=bindings
    original=(await b.service.enable(b.strategy_id,1,b.seed,key='fixed-revision-one'))['binding']
    await b.authoring.save_draft(b.strategy_id,b.source.replace('target_exposure=0.2','target_exposure=0.3'))
    await b.authoring.validate(b.strategy_id);await b.authoring.publish(b.strategy_id)
    assert (await b.service.list())['bindings'][0]['strategy_revision']==1
    with pytest.raises(PaperBindingConflict,match='Pause'):
        await b.service.enable(b.strategy_id,2,b.seed,key='fixed-revision-two')
    await b.service.set_state(original['binding_id'],'PAUSED',key='pause-before-upgrade')
    newer=(await b.service.enable(b.strategy_id,2,b.seed,key='fixed-revision-two'))['binding']
    with pytest.raises(PaperBindingConflict,match='Another binding'):
        await b.service.set_state(original['binding_id'],'ACTIVE',key='resume-old-conflict')
    await b.service.set_state(newer['binding_id'],'PAUSED',key='pause-newer-binding')
    resumed=(await b.service.set_state(original['binding_id'],'ACTIVE',key='resume-fixed-old-binding'))['binding']
    assert resumed['strategy_revision']==1 and resumed['effective_from']>original['effective_from']
    repeated=(await b.service.set_state(original['binding_id'],'ACTIVE',key='reaffirm-fixed-old-binding'))['binding']
    assert repeated['effective_from']==resumed['effective_from']
    await b.service.set_state(original['binding_id'],'PAUSED',key='pause-before-strategy-pause')
    await b.authoring.set_state(b.strategy_id,'PAUSED')
    with pytest.raises(PaperBindingConflict,match='active published'):
        await b.service.set_state(original['binding_id'],'ACTIVE',key='paused-strategy-blocks-resume')


@pytest.mark.integration
async def test_activation_rechecks_source_after_waiting_for_real_account_lock(bindings):
    b=bindings
    transaction=b.connection.transaction();await transaction.start()
    await b.connection.execute("select account_id from trading.accounts where account_id='00000000-0000-0000-0000-000000000010' for update")
    task=asyncio.create_task(b.service.enable(b.strategy_id,1,b.seed,key='post-lock-current-permission'))
    try:
        async with asyncio.timeout(6):
            while True:
                await b.connection.execute('select pg_stat_clear_snapshot()')
                if await b.connection.fetchval("select exists(select 1 from pg_stat_activity where datname=current_database() and wait_event='transactionid' and pid<>pg_backend_pid())"):
                    break
                await asyncio.sleep(.01)
        await b.connection.execute("update market.data_profiles set allow_paper=false where provider_id='parquet_replay'")
        await transaction.commit()
        with pytest.raises(DataUseDeniedError):await task
        assert await b.connection.fetchval('select count(*) from strategy.paper_execution_bindings')==0
    finally:
        if not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError):await task
        if b.connection.is_in_transaction():await transaction.rollback()


@pytest.mark.integration
async def test_binding_rejects_unsupported_portfolio_and_unreconciled_account(bindings):
    b=bindings
    short_id=await publish(b.authoring,b.source.replace('allow_short=False','allow_short=True'))
    with pytest.raises(PaperBindingConflict,match='one matching'):
        await b.service.enable(short_id,1,b.seed,key='short-portfolio-rejected')
    await b.connection.execute("update trading.account_balances set available_cash=available_cash-1 where account_id='00000000-0000-0000-0000-000000000010'")
    with pytest.raises(ValueError,match='PAPER_CASH_LEDGER_MISMATCH'):
        await b.service.enable(b.strategy_id,1,b.seed,key='reconcile-cash-before-enable')
    assert await b.connection.fetchval('select count(*) from strategy.paper_execution_bindings')==0


@pytest.mark.integration
async def test_pause_remains_available_after_rights_or_connection_are_revoked(bindings):
    b=bindings
    first=(await b.service.enable(b.strategy_id,1,b.seed,key='enable-before-rights-change'))['binding']
    await b.connection.execute("update market.data_profiles set allow_paper=false where provider_id='parquet_replay'")
    assert (await b.service.set_state(first['binding_id'],'PAUSED',key='pause-after-rights-change'))['binding']['state']=='PAUSED'
    with pytest.raises(DataUseDeniedError):
        await b.service.set_state(first['binding_id'],'ACTIVE',key='revoked-rights-prevent-resume')
    await b.connection.execute("update market.data_profiles set allow_paper=true where provider_id='parquet_replay'")
    await b.connection.execute("update trading.broker_connections set state='DISABLED' where connection_id='paper_local'")
    with pytest.raises(PaperBindingConflict,match='connection/account'):
        await b.service.set_state(first['binding_id'],'ACTIVE',key='disabled-connection-prevents-resume')
    assert (await b.service.list())['bindings'][0]['state']=='PAUSED'


@pytest.mark.integration
async def test_seed_requires_every_registered_session_not_only_calendar_metadata(bindings):
    b=bindings
    await b.connection.execute("delete from market.market_calendar_sessions where calendar_id='CONTROLLED_F1' and trading_date=(select min(trading_date) from market.market_calendar_sessions where calendar_id='CONTROLLED_F1')")
    with pytest.raises(PaperBindingConflict,match='Every seed bar'):
        await b.service.enable(b.strategy_id,1,b.seed,key='missing-seed-session-refused')
    assert await b.connection.fetchval('select count(*) from strategy.paper_execution_bindings')==0


@pytest.mark.integration
async def test_http_binding_rejects_live_overrides_and_allows_pause_when_disabled(bindings,fresh_database_url,tmp_path,monkeypatch):
    for key,value in {'DATABASE_URL':fresh_database_url,'MVP_RESEARCH_BACKEND':'postgres','TRADING_STATE_BACKEND':'postgres',
            'STRATEGY_STATE_BACKEND':'postgres','PAPER_STRATEGY_ROUTING_ENABLED':'1','ARTIFACT_LOCAL_DIR':str(tmp_path/'f1-objects')}.items():
        monkeypatch.setenv(key,value)
    # The API must use the same verified artifact directory as the seed fixture.
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(bindings.service.snapshots._artifact_store._root))
    app=create_app()
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as client:
            body={'strategy_id':bindings.strategy_id,'revision':1,'seed_snapshot_id':bindings.seed}
            headers={'Idempotency-Key':'http-paper-explicit-enable'}
            bad=await client.post('/v1/paper-strategies',json={**body,'channel':'LIVE'},headers=headers)
            assert bad.status_code==422
            missing=await client.post('/v1/paper-strategies',json={**body,'seed_snapshot_id':str(uuid4())},headers={'Idempotency-Key':'http-missing-seed-history'})
            assert missing.status_code==409
            first=await client.post('/v1/paper-strategies',json=body,headers=headers)
            assert first.status_code==201,first.text
            assert (await client.post('/v1/paper-strategies',json=body,headers=headers)).json()==first.json()
            app.state.strategy_authoring_services.paper_bindings.enabled=False
            response=await client.post('/v1/paper-strategies/'+first.json()['binding']['binding_id']+'/state',json={'state':'PAUSED'},headers={'Idempotency-Key':'http-paper-pause-off'})
            assert response.status_code==200 and response.json()['binding']['state']=='PAUSED'
            assert (await client.get('/v1/paper-strategies')).json()['bindings'][0]['state']=='PAUSED'


@pytest.mark.integration
async def test_factor_binding_verifies_exact_published_proof_without_starting_training(fresh_database_url,f1_fixture,mined):
    import asyncpg
    library,_,_,_,publication=mined
    await library.publish(publication,'paper-factor-explicit-publication')
    authoring=PostgresUserStrategyAuthoringService(fresh_database_url,factor_library=library)
    service=PaperStrategyBindings(fresh_database_url,authoring=authoring,snapshots=f1_fixture.snapshots,factor_library=library,enabled=True)
    source=source_for(f1_fixture).replace('inputs={"ema_fast": 6, "ema_slow": 20}',
        'inputs='+repr({'factors':{'momentum':{'factor_id':str(publication.factor_id),'revision':publication.revision}}})).replace('ctx.close > ctx.ema(20)','ctx.factor("momentum") > 0')
    connection=await asyncpg.connect(fresh_database_url)
    try:
        strategy_id=await publish(authoring,source)
        result=await service.enable(strategy_id,1,f1_fixture.snapshot['snapshot_id'],key='paper-fixed-factor-proof')
        stored=await connection.fetchval('select factor_proofs from strategy.paper_execution_bindings')
        assert json.loads(stored)['momentum']['revision']==publication.revision
        assert await connection.fetchval('select count(*) from factor.mining_runs')==1
        assert await connection.fetchval('select count(*) from trading.order_intents')==0
        binding_id=result['binding']['binding_id']
        await service.set_state(binding_id,'PAUSED',key='pause-fixed-factor-proof')
        await connection.execute("update factor.factor_definitions set formula_hash=repeat('0',64) where factor_id=$1::uuid",str(publication.factor_id))
        from platforms.factor_hub.adapters.postgres_mining_repository import MiningConflict
        with pytest.raises(MiningConflict,match='incompatible|corrupt'):
            await service.set_state(binding_id,'ACTIVE',key='corrupt-factor-proof-refused')
        assert (await service.list())['bindings'][0]['state']=='PAUSED'
    finally:
        await service.close();await authoring.close();await connection.close()
