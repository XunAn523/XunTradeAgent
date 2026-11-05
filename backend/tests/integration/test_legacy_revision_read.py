"""Historical reports keep their version; new computations cannot silently advance it."""
from types import SimpleNamespace

import pytest

from platforms.data_hub.application.snapshot_service import SnapshotRequest
from platforms.data_hub.domain.data_use import DataUseDeniedError
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.factor_hub.application.postgres_research_service import PostgresResearchService


@pytest.mark.integration
async def test_historical_strategy_backtest_keeps_exact_factor_after_latest_changes(fresh_database_url,f1_fixture):
    legacy=PostgresResearchService(None,None,database_url=fresh_database_url,artifact_store=f1_fixture.store,snapshots=f1_fixture.snapshots)
    try:
        run=await legacy.create_factor_run('parquet_replay',f1_fixture.bars[0].instrument_id,CanonicalTimeframe.D1,300,idempotency_key='legacy-original')
        factor=run['candidates'][0]
        pool=await legacy._get_pool()
        # Controlled historical fixture, representing an old publication; no new publication API is used.
        await pool.execute("update factor.factor_revisions set state='PUBLISHED',validation_state='PASSED' where factor_id=$1::uuid",factor['factor_id'])
        await legacy._store_factor_result_artifact({**factor,'state':'PUBLISHED','validation_state':'PASSED'})
        strategy=await legacy.create_strategy(factor['factor_id'],'Historical fixed revision',{'max_target_exposure':.2})
        assert strategy['factor_revision']==1
        f1_fixture.snapshots._query_bars.execute.return_value=SimpleNamespace(bars=tuple(f1_fixture.bars[:60]))
        smaller=await f1_fixture.snapshots.create(SnapshotRequest('parquet_replay',f1_fixture.bars[0].instrument_id,
            CanonicalTimeframe.D1,min_bars=40,max_bars=60),idempotency_key='legacy-newer-input')
        await pool.execute("""insert into factor.factor_revisions(factor_id,revision,dataset_snapshot_id,search_profile_id,
            search_profile_revision,state,formula_tokens,metrics,validation_state) select factor_id,2,$2::uuid,search_profile_id,
            search_profile_revision,'DRAFT',formula_tokens,metrics,'NOT_RUN' from factor.factor_revisions
            where factor_id=$1::uuid and revision=1""",factor['factor_id'],smaller['snapshot_id'])
        await legacy._store_factor_result_artifact({**factor,'revision':2,'snapshot_id':smaller['snapshot_id'],
            'snapshot_hash':smaller['snapshot_hash'],'engine_id':'alpha_master_rl_v1','positions':[-.5]*60})
        report=await legacy.create_backtest('strategy',strategy['strategy_id'],100000,0)
        assert report['factor_revision']==1 and report['snapshot_id']==factor['snapshot_id']
        assert report['engine_version']=='legacy-zero-cost-backtest-v1' and not report['independent_test']
        assert report['validation_origin']=='LEGACY'
        await legacy.evaluate_strategy(strategy['strategy_id'])
        assert (await legacy.get_strategy(strategy['strategy_id']))['factor_revision']==1
        await pool.execute("update market.data_profiles set allow_research=false where provider_id='parquet_replay'")
        with pytest.raises(DataUseDeniedError):
            await legacy.create_backtest('strategy',strategy['strategy_id'],100000,0)
        assert await legacy.get_backtest(report['run_id'])==report
    finally:
        await legacy.close()
