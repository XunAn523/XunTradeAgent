"""Health and coverage are separate. No production services needed."""
import pytest

from apps.operations_service.collection_observation import source_rating, recent_outcomes
from platforms.shared.adapters.postgres.collection_tasks import CollectionTasks
from scripts.audit_collection_gaps import classify, TASKS, LOCAL_TENANT_ID


def test_health_is_recent_and_sample_aware():
    assert source_rating([],None)['health_score'] is None
    assert source_rating(['SUCCEEDED'],.1)['health_state']=='UNKNOWN'
    assert source_rating(['DEAD']*3+['SUCCEEDED']*29,0)['health_state']=='OPEN'
    assert source_rating(['SUCCEEDED']*10,90)['health_state']=='DEGRADED'
    assert source_rating(['SUCCEEDED']*10,.5)['health_state']=='HEALTHY'


def test_current_inventory_cannot_repair_history():
    row = dict(recovered=False, depth=0, provider='eastmoney_public',instrument='test',
               job='bars',adjustment='NONE',requested='30')
    assert classify(row,0)=='NO_CLOSED_BARS'
    assert classify(row,10)=='BELOW_REQUEST_LIMIT'
    assert classify(row,30)=='COUNT_SUFFICIENT_ONLY'
    assert classify(dict(row,job='trade-tape'),0)=='NO_OBSERVATIONS'
    assert classify(dict(row,job='order-book'),2)=='OBSERVATIONS_ONLY'
    assert classify(dict(row,depth=32),0)=='LINEAGE_UNKNOWN'
    assert classify(dict(row,adjustment='FORWARD'),100)=='UNVERIFIABLE'
    assert classify(dict(row,recovered=True),0)=='REDRIVE_SUCCEEDED'


def test_freeze_refuses_mixed_eastmoney_volume_units_without_changing_old_bars():
    from dataclasses import replace
    from datetime import datetime
    from scripts.synthetic_paper_feed import closed_bars
    from platforms.data_hub.application.snapshot_service import DatasetSnapshotService, SnapshotRequest
    a,b = closed_bars(datetime.fromisoformat('2026-12-25T16:00:00+08:00'))[-2:]
    src = replace(a.source,provider_id='eastmoney_public',transformer_version='eastmoney-kline-v1')
    req = SnapshotRequest(src.provider_id,a.instrument_id,a.timeframe,min_bars=1)
    old = replace(a,source=src)
    new = replace(b,source=replace(src,transformer_version='eastmoney-kline-v2'))
    with pytest.raises(ValueError,match='VOLUME_RECOLLECTION_REQUIRED'):
        DatasetSnapshotService._validate_history(req,(old,new))
    DatasetSnapshotService._validate_history(req,(new,))
    assert old == replace(a,source=src)


@pytest.mark.integration
async def test_dead_receipts_distinct_from_successful_redrives(fresh_database_url):
    repo = CollectionTasks(fresh_database_url)
    try:
        pool = await repo.pool()
        for i in range(3):
            task = await repo.enqueue('market-detail','symbol','dead:'+str(i),
                {'provider_id':'eastmoney_public','instrument_id':'symbol','kind':'order-book'})
            grant = await repo.claim(task,'market-detail','local')
            await repo.finish(task,str(grant['lease_token']),completed=False,
                              error='UpstreamSchemaInvalidError',detail={'retryable':False})
        assert (await recent_outcomes(pool))['eastmoney_public','order-book']['health_state']=='OPEN'
        command = await repo.redrive(task,key='recovered:1',reason='repaired')
        retry = str(command['new_dispatch_id'])
        grant = await repo.claim(retry,'market-detail','local')
        await repo.finish(retry,str(grant['lease_token']),completed=True)
        assert (await recent_outcomes(pool))['eastmoney_public','order-book']['health_state']=='DEGRADED'
        original = await pool.fetch(TASKS,LOCAL_TENANT_ID)
        assert len(original)==3 and sum(row['recovered'] for row in original)==1
    finally:
        await repo.close()
