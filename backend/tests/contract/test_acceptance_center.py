"""Exercise the read model with local files, no running workers or services."""
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from apps.api.src import acceptance_center as center
from apps.api.src.routers.workflows import router

NOW = datetime(2026, 1, 8, 8, tzinfo=timezone.utc)
FIRST = datetime(2026, 1, 5, 7, tzinfo=timezone.utc)
SECRET = 'DO_NOT_RETURN_THIS_VALUE'


def write(path, doc):
    path.write_text(json.dumps(doc), encoding='utf-8')


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


@pytest.fixture
def records(tmp_path, monkeypatch):
    class EvidenceClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW.astimezone(tz)
    monkeypatch.setattr(center, 'datetime', EvidenceClock)
    monkeypatch.setenv('XUNTRADE_ACCEPTANCE_ROOT', str(tmp_path))
    files = []
    for prefix, gates, reason in [('a', center.A_GATES, 'A_LOOP_VERIFIED'),
                                  ('b', center.PA_GATES, 'PA_NATURAL_ROUNDTRIP_VERIFIED')]:
        folder = tmp_path / f'{prefix}-loop-1'
        folder.mkdir()
        run_id = str(uuid4())
        source = dict(scope='OWNED_SYNTHETIC', attempts=[dict(cost_upper_cny='0.008')],
                      workflow_upper_cny='0.00800000', api_key=SECRET)
        evidence = dict(run_id=run_id, state='PASS', reason=reason, live_qualified=False,
                        new_model_calls=0, process=42, checked_at=NOW.isoformat(),
                        stop_before=(NOW + timedelta(days=7)).isoformat(),
                        next_close=None, gates=[], private=SECRET)
        detail = {
            'a_actual_dates': dict(clock_evidence='WALL_CLOCK_ONLY', verified_window_sessions=3, required_sessions=3,
                                   candidate_sessions=[dict(trading_date=f'2026-01-0{i}', open_at=f'2026-01-0{i}T09:30:00+08:00',
                                                            close_at=f'2026-01-0{i}T15:00:00+08:00') for i in (5,6,7)]),
            'a_session_projection': dict(verified=3, required=3),
            'a_runtime_feedback': dict(decision=dict(action='OBSERVE')),
            'pa_finance': dict(quantity='0.00', fill_count=2),
            'pa_actual_roundtrip': dict(linked_to_latest_cycle=True, fill_count=2, wall_clock_eligible_fills=2),
        }
        for name in sorted(gates):
            evidence['gates'].append(dict(name=name, state='PASS', evidence=detail.get(name, dict(cash=SECRET)),
                                          reason='A_NO_SUPPORTED_CHANGE_STOPPED' if name == 'a_loop_outcome' else SECRET))
        if prefix == 'a':
            source['run_id'] = run_id
            evidence.update(scope=center.SCOPES['A'], workflow_state='COMPLETED', orders=0, fills=0, observed=3,
                            required=3, real_alpha_qualified=False, clock_evidence='WALL_CLOCK_ONLY',
                            sessions=[dict(date=f'2026-01-0{i}', eligible=True) for i in (5,6,7)])
        else:
            source['pa'] = dict(run_id=run_id, plan=dict(plan_hash='a' * 64, valid_until=FIRST.isoformat()), verified=True)
            evidence.update(scope=center.SCOPES['PA'], approval='HUMAN_CONFIRMED', plan_hash='a' * 64,
                            workflow_state='OBSERVING', orders=[dict(private=SECRET, source_type='AGENT', side='BUY'),
                                                               dict(source_type='PROTECTION', side='SELL')],
                            fills=2, observed=2,
                            closed_dates=['2026-01-05', '2026-01-06'], pending_count=0, protection_count=0,
                            reconciliations=2, quantity='0.00')
        write(folder / f'{prefix}-real.json', source)
        files.append(folder / 'paper-status.json')
        write(files[-1], evidence)
    return files


def test_refresh_leaves_watcher_file_closed_until_replacement(records, monkeypatch):
    from pathlib import Path

    path = records[0]
    assert center.snapshot()['flows'][0]['state'] == 'PASS'
    new = path.with_suffix('.new')
    write(new, read(path) | dict(state='STOPPED', reason='OPERATOR_STOP'))
    with monkeypatch.context() as patch:
        patch.setattr(Path, 'open', lambda *args, **kwargs: pytest.fail('reopened an unchanged receipt'))
        assert center.snapshot()['flows'][0]['state'] == 'PASS'
    new.replace(path)
    assert center.snapshot()['flows'][0]['state'] == 'STOPPED'


def test_terminal_and_redaction(records):
    before = [p.read_bytes() for p in records]
    summary = center.snapshot()
    assert summary['read_only'] and summary['calendar']['required'] == 59
    assert SECRET not in json.dumps(summary)
    assert all(f['state'] == 'PASS' and f['observer'] == 'FINISHED' for f in summary['flows'])
    a, pa = summary['flows']
    assert a['orders'] == 0 and pa['orders'] == 2 and a['quantity'] is None and pa['required'] is None
    assert pa['fee_upper_cny'] == '0.00800000'
    assert all('process' not in f and 'plan_hash' not in f for f in (a, pa))
    assert [p.read_bytes() for p in records] == before


def test_early_completion_requires_all_gates(records):
    a = read(records[0])
    keep = ('run_id', 'scope', 'live_qualified', 'new_model_calls', 'process', 'checked_at', 'stop_before', 'gates')
    early = {k: a[k] for k in keep} | dict(state='COMPLETED', reason='RUN_ENDED')
    write(records[0], early)
    result = center.snapshot()['flows'][0]
    assert result['state'] == 'PASS' and result['observed'] == 3 and result['fills'] is None
    early['gates'] = [g for g in a['gates'] if g['name'] != 'a_loop_outcome']
    write(records[0], early)
    assert center.snapshot()['flows'][0]['state'] == 'ERROR'


def test_feedback_change_requires_successor(records):
    path = records[0]
    doc = read(path)
    gates = {g['name']: g for g in doc['gates']}
    gates['a_runtime_feedback']['evidence']['decision']['action'] = 'COMBINATION'
    gates['a_loop_outcome']['reason'] = 'A_SUCCESSOR_VALIDATED_AND_SELECTED'
    gates['a_authority']['reason'] = 'A_ACTIVE_SUCCESSOR_AUTHORITY_VERIFIED'
    write(path, doc)
    assert center.snapshot()['flows'][0]['state'] == 'ERROR'
    doc['gates'].append(dict(name='a_successor_model_proposals', state='PASS', reason='A_REAL_MODEL_PROPOSALS_VERIFIED'))
    write(path, doc)
    assert center.snapshot()['flows'][0]['state'] == 'PASS'


@pytest.mark.parametrize('index,patch', [
    (0, dict(scope='LIVE')), (0, dict(live_qualified=True)), (0, dict(new_model_calls=1)),
    (0, dict(clock_evidence='REPLAY')), (0, dict(observed=2)), (0, dict(gates=[])),
    (0, dict(checked_at='2026-01-02')), (0, dict(run_id=str(uuid4()))),
    (1, dict(plan_hash='b' * 64)), (1, dict(approval='AUTO')), (1, dict(quantity='NaN')),
    (1, dict(orders=[])), (1, dict(closed_dates=['2026-01-05', '2026-01-05'])),
    (1, dict(fills=0)), (1, dict(quantity='100')), (1, dict(protection_count=1)), (1, dict(pending_count=1)),
])
def test_never_report_false_pass(records, index, patch):
    path = records[index]
    write(path, read(path) | patch)
    results = center.snapshot()['flows']
    assert results[index]['state'] in {'UNAVAILABLE', 'ERROR'}
    assert results[1 - index]['state'] == 'PASS'


def test_inconsistent_finance_cannot_pass(records):
    path = records[1]
    status = read(path)
    next(g for g in status['gates'] if g['name'] == 'pa_finance')['evidence']['quantity'] = '100'
    write(path, status)
    assert center.snapshot()['flows'][1]['state'] == 'ERROR'


@pytest.mark.parametrize('state', ['ERROR', 'STOPPED'])
def test_stale_order_evidence_hidden_after_failed_check(records, state, monkeypatch):
    monkeypatch.setattr(center, '_process', lambda *args: 'UNKNOWN')
    write(records[1], read(records[1]) | dict(state=state, reason=SECRET, next_close=NOW.isoformat()))
    result = center.snapshot()['flows'][1]
    assert result['state'] == state and result['next_close'] is None
    assert not result['gates'] and result['fills'] is None and SECRET not in str(result)


@pytest.mark.parametrize('offset,observer', [(1800, 'RUNNING'), (-60, 'RUNNING'), (-970, 'OVERDUE')])
def test_sleep_is_normal_until_next_close(records, monkeypatch, offset, observer):
    script = records[0].parent / 'paper_watch.py'
    checked = FIRST - timedelta(days=2)
    fake = SimpleNamespace(cmdline=lambda: ['python', str(script), '--watch'],
                           create_time=lambda: checked.timestamp(), is_running=lambda: True)
    monkeypatch.setattr(center.psutil, 'Process', lambda _: fake)
    data = read(records[0])
    data['gates'][-1]['state'] = 'WAIT'
    write(records[0], data | dict(state='WAIT', checked_at=checked.isoformat(), observed=0, sessions=[],
                                  next_close=FIRST.isoformat(),
                                  reason='PAPER_ACTUAL_TRADING_DATES_PENDING'))
    result = center._inspect(records[0].parent.parent,'A',FIRST-timedelta(seconds=offset))
    assert result['observer'] == observer and result['state'] == 'WAIT'
    fake.create_time = lambda: NOW.timestamp()
    assert center.snapshot()['flows'][0]['observer'] == 'OFFLINE'
    fake.create_time = lambda: checked.timestamp()
    fake.cmdline = lambda: ['python', str(script) + '.other', '--watch']
    assert center.snapshot()['flows'][0]['observer'] == 'OFFLINE'


def test_bad_evidence_isolated(records, monkeypatch):
    records[0].unlink()
    assert center.snapshot()['flows'][0]['reason'] == 'EVIDENCE_MISSING'
    for bad in ('{', 'x' * (center.MAX_BYTES + 1)):
        records[0].write_text(bad, encoding='utf-8')
        a, pa = center.snapshot()['flows']
        assert a['reason'] == 'EVIDENCE_INVALID' and pa['state'] == 'PASS'
    monkeypatch.setattr(center, '_calendar', lambda: (_ for _ in ()).throw(OSError()))
    assert center.snapshot()['calendar']['state'] == 'UNKNOWN'


@pytest.mark.parametrize('closed,as_of', [
    (['2026-01-05','2026-01-06'], '2026-01-06T14:59:59+08:00'),
    (['2026-01-05','2026-01-06'], '2026-01-05T15:00:00+08:00'),
    (['2026-01-03','2026-01-05'], NOW.isoformat()),
    (['2026-01-05','2026-01-07'], NOW.isoformat()),
    (['2026-01-05','2026-01-09'], NOW.isoformat()),
])
def test_ineligible_roundtrip_is_hidden(records, closed, as_of):
    path = records[1]
    write(path, read(path) | dict(closed_dates=closed,checked_at=as_of))
    a, pa = center.snapshot()['flows']
    assert a['state'] == 'PASS'
    assert pa['state'] == 'ERROR' and pa['alert'] == 'DATE_EVIDENCE_INVALID'
    assert pa['timeline'] == [] and pa['gates'] == []


def test_unreviewed_calendar_and_tampered_a_session(records):
    path = records[0]
    data = read(path)
    write(path, data | dict(calendar_version='unknown'))
    assert center.snapshot()['flows'][0]['alert'] == 'DATE_EVIDENCE_INVALID'
    data['sessions'][2]['date'] = '2026-01-08'
    write(path, data)
    assert center.snapshot()['flows'][0]['alert'] == 'DATE_EVIDENCE_INVALID'


def test_missed_window_has_priority_over_sleep(records, monkeypatch):
    path = records[1]
    data = read(path)
    monkeypatch.setattr(center,'_process',lambda *args:'RUNNING')
    write(path,data | dict(state='WAIT',closed_dates=[],observed=0, next_close=FIRST.isoformat(),
                           checked_at=(FIRST-timedelta(hours=5)).isoformat(),reason='WAITING_ENTRY_CLOSE'))
    result = center.snapshot()['flows'][1]
    assert result['alert'] == 'MISSED_WINDOW' and result['progress'] == 'OVERDUE'
    assert result['timeline'] == [dict(date='2026-01-05',state='PENDING')]


def test_probe_is_independent_of_success_and_expires(records):
    p = records[1].with_name('database-status.json')
    data = dict(flow='PA',run_id=read(records[1])['run_id'],scope='SYNTHETIC_PAPER_ONLY',
                state='UNREACHABLE',checked_at=NOW.isoformat())
    write(p,data)
    a, pa = center.snapshot()['flows']
    assert a['database']=='EVIDENCE_ONLY' and len(a['timeline']) == 3
    assert pa['database']=='UNREACHABLE' and pa['state']=='PASS'
    for change in (dict(run_id=str(uuid4())),dict(scope='LIVE'),
                   dict(checked_at=(NOW-timedelta(seconds=121)).isoformat())):
        write(p,data | change)
        assert center.snapshot()['flows'][1]['database']=='EVIDENCE_ONLY'


def test_local_only_route(records):
    app = FastAPI()
    app.include_router(router)
    url = '/v1/quant-workflows/acceptance'
    with TestClient(app, base_url='http://localhost', client=('127.0.0.1', 51421)) as client:
        response = client.get(url)
        assert response.status_code == 200 and response.headers['cache-control'] == 'no-store'
        assert response.json()['read_only']
        assert client.post(url).status_code == 405
        assert client.get(url, headers={'X-Forwarded-For': '127.0.0.1'}).status_code == 403
        assert client.get(url, headers={'Host': 'external.invalid'}).status_code == 403
    with TestClient(app, base_url='http://localhost', client=('192.0.2.1', 51421)) as remote:
        assert remote.get(url).status_code == 403
