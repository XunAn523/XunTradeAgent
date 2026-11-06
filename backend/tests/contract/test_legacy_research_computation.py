"""A frozen pre-refactor numerical result, independent of either store."""
from copy import deepcopy
import json
from pathlib import Path

from platforms.data_hub.domain.timeframe import CanonicalTimeframe
from platforms.factor_hub.application.mvp_research_service import MvpResearchService
from platforms.factor_hub.domain.legacy_research import deterministic_run_from_snapshot


def test_shared_computation_preserves_complete_frozen_legacy_result(monkeypatch):
    fixture = json.loads((Path(__file__).parents[1] / 'fixtures/legacy-research-v1.json').read_text(encoding='utf-8'))
    original = deepcopy(fixture['bars'])
    expected = fixture['run']
    arguments = {key: expected[key] for key in ('provider_id', 'instrument_id', 'snapshot_id', 'snapshot_hash', 'created_at', 'engine_id')}
    arguments.update(timeframe=CanonicalTimeframe(expected['timeframe']), bars=tuple(fixture['bars']))
    assert deterministic_run_from_snapshot(run_id=expected['run_id'], **arguments) == expected
    assert deterministic_run_from_snapshot(run_id=expected['run_id'], **arguments) == expected
    assert fixture['bars'] == original
    monkeypatch.setattr('platforms.factor_hub.application.mvp_research_service.new_uuid7', lambda: expected['run_id'])
    assert MvpResearchService.deterministic_run_from_snapshot(**arguments) == expected
