import json
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from platforms.workflow_hub.adapters.pa_compact import (
    COMPACT_PROMPT_VERSION, CompactPaperEngine, compact_daily_rows, expand_daily_rows,
)
from platforms.workflow_hub.adapters.pa_engine import PAEngineProvider, PROMPT_VERSION
from scripts.synthetic_paper_feed import closed_bars


def sample():
    return closed_bars(datetime(2026, 12, 25, 10, tzinfo=timezone.utc))[-300:]


def test_lossless_and_small_on_daily_replay():
    rows = [bar.to_dict() for bar in sample()]
    for row in rows:
        for key in ('open', 'high', 'low', 'close', 'volume', 'turnover'):
            row[key] = format(Decimal(row[key]), '.10f')
    table = compact_daily_rows(rows)
    assert list(expand_daily_rows(json.loads(json.dumps(table)))) == rows
    assert len(table['rows']) == 300 and table['columns'] == ['YYYYMMDD', 'close']
    assert len(json.dumps(table)) < len(json.dumps(rows)) / 10
    assert table['rows'][-1][0] == '20261225'


def test_exceptions_become_columns_and_never_silent_imputation():
    rows = [bar.to_dict() for bar in sample()]
    rows[10] = dict(rows[10], high='31.12', revision=2, volume=None, turnover=None)
    rows[22] = dict(rows[22], close_time=rows[22]['close_time'].replace('15:00', '14:30'))
    table = compact_daily_rows(rows)
    assert set(('high', 'volume', 'turnover', 'close_time', 'revision')) <= set(table['columns'])
    assert list(expand_daily_rows(table)) == rows
    rows[2]['is_closed'] = False
    with pytest.raises(ValueError, match='CLOSED_ROWS'):
        compact_daily_rows(rows)


def test_compact_requires_frozen_owned_snapshot():
    bars = sample()
    snapshot = SimpleNamespace(fixture_version='OWNED_SYNTHETIC_D0_PA_V1', forming_bar=None,
                               timeframe='1d', instrument_id=bars[0].instrument_id, closed_bars=bars,
                               to_dict=lambda: {'snapshot_hash':'f'*64})
    encoded = CompactPaperEngine._snapshot_context(snapshot)
    assert encoded['snapshot_hash'] == 'f'*64 and encoded['closed_bars']['count'] == 300
    for key, val in [('closed_bars', bars[1:]), ('fixture_version', None), ('forming_bar', bars[0])]:
        with pytest.raises(ValueError, match='OWNED_DAILY'):
            CompactPaperEngine._snapshot_context(SimpleNamespace(**(vars(snapshot) | {key: val})))


def test_compact_is_opt_in_with_distinct_approval_identity(monkeypatch):
    for key, value in {'XUNTRADE_LOAD_LOCAL_CONFIG':'0', 'AGENT_LLM_ACTIVE_PROVIDER':'controlled',
                       'AGENT_LLM_PROVIDERS_JSON':'', 'AGENT_LLM_BASE_URL':'https://api.deepseek.com',
                       'AGENT_LLM_MODEL':'deepseek-flash', 'AGENT_LLM_API_KEY':'offline-test'}.items():
        monkeypatch.setenv(key, value)
    standard, compact = PAEngineProvider(), PAEngineProvider(compact=True)
    assert standard.metadata()['prompt_version'] == PROMPT_VERSION
    assert compact.metadata()['prompt_version'] == COMPACT_PROMPT_VERSION
    assert compact.metadata()['configuration_hash'] != standard.metadata()['configuration_hash']
    assert isinstance(compact.engine(), CompactPaperEngine)
    assert not isinstance(standard.engine(), CompactPaperEngine)
