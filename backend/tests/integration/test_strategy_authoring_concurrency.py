import asyncio

import pytest

from apps.api.tests.test_user_strategy_authoring_api import _source
from platforms.strategy_hub.application.authoring_service import PostgresUserStrategyAuthoringService


@pytest.mark.integration
async def test_concurrent_publication_allocates_distinct_immutable_revisions(fresh_database_url):
    import asyncpg
    authoring=PostgresUserStrategyAuthoringService(fresh_database_url)
    connection=await asyncpg.connect(fresh_database_url)
    try:
        strategy_id=(await authoring.create("Concurrent publication"))["strategy_id"]
        await authoring.save_draft(strategy_id,_source())
        await authoring.validate(strategy_id)
        await asyncio.gather(*(authoring.publish(strategy_id) for _ in range(4)))
        revisions=await connection.fetch("select revision,revision_hash from strategy.user_strategy_revisions where strategy_id=$1::uuid order by revision",strategy_id)
        assert [row["revision"] for row in revisions]==[1,2,3,4]
        assert len({row["revision_hash"] for row in revisions})==4
    finally:
        await connection.close()
        await authoring.close()


@pytest.mark.integration
@pytest.mark.parametrize("operation",["validate","publish"])
async def test_draft_change_cannot_commit_stale_validation_or_publication(fresh_database_url,monkeypatch,operation):
    import asyncpg
    authoring=PostgresUserStrategyAuthoringService(fresh_database_url)
    connection=await asyncpg.connect(fresh_database_url)
    try:
        strategy_id=(await authoring.create("Draft change "+operation))["strategy_id"]
        await authoring.save_draft(strategy_id,_source())
        await authoring.validate(strategy_id)
        get=authoring.get
        mutated=False
        async def read_then_change(identifier):
            nonlocal mutated
            previous=await get(identifier)
            if not mutated:
                mutated=True
                await connection.execute("""update strategy.user_strategy_drafts set source_text='invalid new source',
                    canonical_definition=null,validation_hash=null,validation_state='DRAFT' where strategy_id=$1::uuid""",identifier)
            return previous
        monkeypatch.setattr(authoring,"get",read_then_change)
        with pytest.raises(ValueError,match="draft changed"):
            await getattr(authoring,operation)(strategy_id)
        current=await get(strategy_id)
        assert current["draft"]["source_text"]=="invalid new source" and current["draft"]["validation_state"]=="DRAFT"
        assert current["revisions"]==[]
    finally:
        await connection.close()
        await authoring.close()
