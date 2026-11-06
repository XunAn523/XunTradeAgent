"""Run only inside the archived pre-optimization backend in a separate process."""
import ast
import asyncio
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import asyncpg
from platforms.agent_trading_hub.application.resolve_analysis_input import AnalysisInputGateway
from platforms.data_hub.application.snapshot_service import DatasetSnapshotService
from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.factor_hub.application.postgres_research_service import PostgresResearchService
from platforms.shared.adapters.object_store.filesystem_artifact_store import FilesystemArtifactStore
from platforms.strategy_hub.application.authoring_service import PostgresUserStrategyAuthoringService


async def main():
    mode, output, root = sys.argv[1:]
    old_backend = Path(os.environ['XUNTRADE_LEGACY_BACKEND_ROOT']).resolve()
    assert Path(__import__('platforms').__path__[0]).resolve() == old_backend / 'platforms'
    bars = AnalysisInputGateway._builtin_replay_bars('EQUITY:CN.SSE:600519', CanonicalTimeframe.D1, 60)
    query = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(bars=bars)))
    snapshots = DatasetSnapshotService(database_url=os.environ['MIGRATION_DATABASE_URL'],
        artifact_store=FilesystemArtifactStore(Path(root)), query_bars=query, history_reader=None)
    research = PostgresResearchService(query, None, database_url=os.environ['MIGRATION_DATABASE_URL'],
        artifact_store=FilesystemArtifactStore(Path(root)), snapshots=snapshots)
    authoring = PostgresUserStrategyAuthoringService(os.environ['MIGRATION_DATABASE_URL'])
    try:
        if mode == 'seed':
            run = await research.create_factor_run('parquet_replay', bars[0].instrument_id,
                CanonicalTimeframe.D1, 60, idempotency_key='old-release-fixed-action')
            factor = run['candidates'][0]
            await research.publish_factor(factor['factor_id'])
            try:
                strategy = await research.create_strategy(factor['factor_id'], 'Original fixed revision',
                    {'max_target_exposure': .2}, idempotency_key='old-release-strategy')
            except asyncpg.DataError as error:
                # This old release commits the strategy before passing an ISO string
                # to a timestamptz parameter during evaluation. Do not patch old code.
                assert "expected a datetime.date or datetime.datetime instance, got 'str'" in str(error)
                pool = await research._get_pool()
                identifier = await pool.fetchval("select strategy_id from strategy.strategies where name='Original fixed revision'")
                strategy = await research.get_strategy(str(identifier))
            report = await research.create_backtest('strategy', strategy['strategy_id'], 100000, 0)
            user = await authoring.create('Original Python DSL')
            tree = ast.parse((old_backend / 'apps/api/tests/test_user_strategy_authoring_api.py').read_text(encoding='utf-8'))
            function = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == '_source')
            source = ast.literal_eval(next(node.value for node in function.body if isinstance(node, ast.Return)))
            await authoring.save_draft(user['strategy_id'], source)
            validated = await authoring.validate(user['strategy_id'])
            assert validated['draft']['validation_state'] == 'VALIDATED', validated
            user = await authoring.publish(user['strategy_id'])
            value = {'run': await research.get_run(run['run_id']), 'strategy': strategy,
                'report': report, 'user': user}
        else:
            assert mode == 'read'
            pool = await research._get_pool()
            assert await pool.fetchval('show default_transaction_read_only') == 'on'
            original = json.loads(Path(output).read_text(encoding='utf-8'))
            value = {'run': await research.get_run(original['run']['run_id']),
                'strategy': await research.get_strategy(original['strategy']['strategy_id']),
                'report': await research.get_backtest(original['report']['run_id']),
                'user': await authoring.get(original['user']['strategy_id'])}
            assert value == original, 'Old read-only release changed an original receipt'
        Path(output).write_text(json.dumps(value, ensure_ascii=False), encoding='utf-8')
    finally:
        await authoring.close()
        await research.close()


if __name__ == '__main__':
    asyncio.run(main())
