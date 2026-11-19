import pytest

from platforms.workflow_hub.application.study import StudyDesignService
from tests.integration.test_kafka_dispatch import dispatch_environment
from tests.integration.test_quant_workflow_repository import grant
from tests.workflow_support import technical_pipeline,pump_until


@pytest.mark.parametrize('mode',['synthetic_paper','research'])
async def test_frozen_whole_bundle_qualifies_once_then_blocks_further_search(mode,dispatch_environment,tmp_path,monkeypatch):
    monkeypatch.setenv('ARTIFACT_LOCAL_DIR',str(tmp_path/'archives'))
    monkeypatch.setenv('WORKFLOW_COMPUTE_DIR',str(tmp_path/'compute'))
    async with technical_pipeline(dispatch_environment,tmp_path,mode=mode) as f:
        await pump_until(f,'INDEPENDENT_VALIDATION')
        identifier=f.run['run_id'];pool=await f.repo.pool()
        selected=await f.independent.selection(identifier)
        # Valid owner, wrong bundle: it must fail before reading/sealing holdout.
        current=await grant(f.repo,identifier);context=await f.repo.begin(current)
        context['_lease']={'dispatch_id':str(current['dispatch_id']),'token':str(current['lease_token'])}
        with pytest.raises(ValueError,match='selection'):
            await f.independent.input(context,'0'*64)
        assert await pool.fetchval('select holdout_bundle_hash from workflow.study_designs') is None
        await f.repo.finish(str(current['dispatch_id']),str(current['lease_token']),completed=False)
        if mode=='synthetic_paper':await pump_until(f,'PAPER_ADMISSION')
        else:
            # The terminal research step keeps its stage identity.
            import asyncio
            from tests.integration.test_kafka_dispatch import kafka_delivery
            for _ in range(40):
                await asyncio.sleep(.06)
                row=await pool.fetchrow("select * from core.dispatch_tasks where state in ('PENDING','WAITING') and eligible_at<=clock_timestamp() order by created_at limit 1")
                if row:
                    consumer,_=await kafka_delivery(dispatch_environment,row['kind'],str(row['dispatch_id']),f.handlers[row['kind']])
                    await consumer.repository.close()
                if (await f.repo.get_run(identifier))['state']=='COMPLETED':break
            assert (await f.repo.get_run(identifier))['state']=='COMPLETED'
        qualification=await f.independent.get(identifier)
        assert qualification['passed'] and qualification['scope']=='SYNTHETIC_PAPER_ONLY'
        assert not qualification['real_alpha_qualified'] and not qualification['live_qualified']
        result=await f.results.get(identifier,0,'INDEPENDENT_BUNDLE',include_series=True)
        assert result['metadata']['bundle_hash']==selected['bundle_hash']
        assert not result['metadata']['feedback_allowed'] and result['metadata']['llm_feedback'] is None
        assert await pool.fetchval('select count(*) from workflow.bundle_qualifications')==1
        assert await pool.fetchval('select sum(trial_count) from workflow.backtest_admissions')==7
        assert f.provider.calls==1 and await pool.fetchval('select count(*) from trading.orders')==0
        with pytest.raises(ValueError,match='grant'):
            await StudyDesignService(f.repo,f.snapshots).research_input(identifier)
        with pytest.raises(Exception,match='immutable'):
            await pool.execute('update workflow.bundle_qualifications set passed=false where run_id=$1::uuid',identifier)
