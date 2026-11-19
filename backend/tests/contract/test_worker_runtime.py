import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from scripts.worker_runtime import WorkerLauncher,WorkerRuntimeConflict,runtime_plan,settings_hash,verify_dependencies


def test_worker_plan_tracks_modes_without_probing_or_exposing_config(monkeypatch):
    assert runtime_plan()['workers']==[]
    monkeypatch.setenv('DATABASE_URL','postgresql://private-name:private-password@127.0.0.1:1/private-db')
    monkeypatch.setenv('MVP_RESEARCH_BACKEND','postgres')
    research=runtime_plan()
    assert [row['component'] for row in research['workers']]==['versioned-backtest']
    monkeypatch.setenv('FACTOR_MINING_ENABLED','1')
    assert [row['component'] for row in runtime_plan()['workers']]==['versioned-backtest','factor-mining']
    monkeypatch.setenv('TRADING_STATE_BACKEND','postgres');monkeypatch.setenv('STRATEGY_STATE_BACKEND','postgres')
    monkeypatch.setenv('PAPER_STRATEGY_ROUTING_ENABLED','1')
    plan=runtime_plan()
    assert len(plan['workers'])==5 and plan['paper_strategy_routing'] and plan['extras']==['events','storage']
    assert 'private-' not in json.dumps(plan) and len(settings_hash())==64
    monkeypatch.setenv('TRADING_STATE_BACKEND','memory')
    with pytest.raises(WorkerRuntimeConflict,match='persistent'):runtime_plan()


def test_worker_plan_rejects_missing_group_and_invalid_configuration(monkeypatch):
    monkeypatch.setattr('importlib.util.find_spec',lambda name:None)
    with pytest.raises(WorkerRuntimeConflict,match='events'):verify_dependencies({'extras':['events']})
    monkeypatch.setenv('MVP_RESEARCH_BACKEND','typo')
    with pytest.raises(ValueError,match='MVP_RESEARCH_BACKEND'):runtime_plan()


def test_launcher_deduplicates_and_stops_only_its_exact_owned_child(tmp_path):
    backend=Path(__file__).resolve().parents[2]
    launcher=WorkerLauncher(backend,directory=tmp_path)
    module='tests.worker_fixture';component='controlled-worker'
    try:
        first=launcher.start(component,module,'a'*64)
        log=tmp_path/(component+'.out.log')
        deadline=time.monotonic()+3
        while not log.read_text().strip() and time.monotonic()<deadline:time.sleep(.01)
        child=json.loads(log.read_text().splitlines()[0])
        assert Path(child['executable'])==Path(sys.executable) and child['prefix']==sys.prefix
        again=launcher.start(component,module,'a'*64)
        assert first['pid']==again['pid'] and again['state']=='ALREADY_RUNNING'
        with pytest.raises(WorkerRuntimeConflict,match='configuration changed'):launcher.start(component,module,'b'*64)
        record=launcher.read_record(launcher.record_path(component))
        assert launcher.owned({**record,'created_at':record['created_at']+10},module) is None
        assert launcher.owned({**record,'backend':str(tmp_path)},module) is None
        with pytest.raises(WorkerRuntimeConflict,match='unmanaged'):launcher.start('second-owner',module,'a'*64)
        launcher.record_path(component).write_text(json.dumps({**record,'created_at':record['created_at']+10}),encoding='utf-8')
        try:
            with pytest.raises(WorkerRuntimeConflict,match='ownership changed'):launcher.stop(component,module)
        finally:launcher.record_path(component).write_text(json.dumps(record),encoding='utf-8')
        other=WorkerLauncher(tmp_path,directory=tmp_path/'another-checkout')
        assert other.owned(record,module) is None
        assert launcher.stop(component,module)['state']=='STOPPED'
        assert launcher.stop(component,module)['state']=='STOPPED'
    finally:launcher.stop(component,module)


def test_same_module_in_two_checkouts_does_not_alias_ownership(tmp_path):
    backend=Path(__file__).resolve().parents[2]
    second=tmp_path/'other-checkout';(second/'tests').mkdir(parents=True)
    (second/'tests/__init__.py').write_text('',encoding='utf-8')
    (second/'tests/worker_fixture.py').write_text('import time;time.sleep(60)',encoding='utf-8')
    (second/'apps').mkdir();source=second/'apps/owned_source.py';source.write_text('VERSION=1',encoding='utf-8')
    first=WorkerLauncher(backend,directory=tmp_path/'first-registry')
    other=WorkerLauncher(second,directory=tmp_path/'second-registry')
    module='tests.worker_fixture';component='controlled-worker'
    try:
        fingerprint=settings_hash(second)
        a=first.start(component,module,'a'*64);b=other.start(component,module,fingerprint)
        assert a['pid']!=b['pid']
        source.write_text('VERSION=2',encoding='utf-8')
        with pytest.raises(WorkerRuntimeConflict,match='configuration changed'):other.start(component,module,settings_hash(second))
        first.stop(component,module)
        assert other.owned(other.read_record(other.record_path(component)),module) is not None
    finally:
        first.stop(component,module);other.stop(component,module)


def test_cli_check_does_not_create_worker_registry():
    backend=Path(__file__).resolve().parents[2]
    registry=backend/'var/runtime/workers'
    before={path.name:path.stat().st_mtime_ns for path in registry.glob('*')}
    result=subprocess.run([sys.executable,'-m','scripts.worker_runtime','--check'],cwd=backend,capture_output=True,text=True,timeout=10)
    assert result.returncode==0,result.stdout+result.stderr
    data=json.loads(result.stdout)
    assert data['mode']=='LOCAL_DEMO' and data['workers']==[]
    assert {path.name:path.stat().st_mtime_ns for path in registry.glob('*')}==before


def test_model_credentials_only_reach_explicit_model_workers_and_change_fingerprint(monkeypatch,tmp_path):
    from scripts.worker_runtime import worker_environment
    monkeypatch.setenv('XUNTRADE_STACK_PROFILE','unified')
    monkeypatch.setenv('AGENT_LLM_PROVIDERS_JSON',json.dumps({'providers':[{'api_key_env':'CONTROLLED_NEW_MODEL_KEY'}]}))
    monkeypatch.setenv('CONTROLLED_NEW_MODEL_KEY','controlled-value-a')
    monkeypatch.setenv('AGENT_ANALYSIS_ENGINE','openai_compatible')
    assert worker_environment('agent-analysis')['CONTROLLED_NEW_MODEL_KEY']=='controlled-value-a'
    assert worker_environment('factor-proposal')['CONTROLLED_NEW_MODEL_KEY']=='controlled-value-a'
    controller=worker_environment('quant-workflow')
    assert 'CONTROLLED_NEW_MODEL_KEY' not in controller and controller['AGENT_LLM_PROVIDERS_JSON']
    assert controller['XUNTRADE_LOAD_LOCAL_CONFIG']=='0'
    for component in ('factor-mining','versioned-backtest','market-collector','analytics-projection','outbox-publisher'):
        environment=worker_environment(component)
        assert 'CONTROLLED_NEW_MODEL_KEY' not in environment
        assert environment['AGENT_ANALYSIS_ENGINE']=='deterministic'
    first=settings_hash(tmp_path)
    monkeypatch.setenv('CONTROLLED_NEW_MODEL_KEY','controlled-value-b')
    assert settings_hash(tmp_path)!=first
