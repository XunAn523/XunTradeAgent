"""Read the two isolated Paper observers without importing their executable scripts."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import lru_cache
import json
import os
from pathlib import Path
import re
import threading
from urllib.parse import urlsplit
from uuid import UUID

import psutil
from fastapi import HTTPException, Request
from apps.api.src.acceptance_dates import progress, verify_dates

DEFAULT_ROOT = Path(__file__).resolve().parents[3] / 'var' / 'validation'
MAX_BYTES = 1 << 20
SCOPES = {'A': 'OWNED_SYNTHETIC_PAPER', 'PA': 'SYNTHETIC_PAPER_ONLY'}
A_GATES = {'a_finance', 'a_model_proposals', 'a_authority', 'a_actual_dates',
           'a_session_projection', 'a_runtime_feedback', 'a_loop_outcome'}
PA_GATES = {'pa_finance', 'pa_feedback', 'pa_model_stages', 'pa_actual_roundtrip'}
REASONS = set("""
    PAPER_ACTUAL_TRADING_DATES_PENDING A_LOOP_VERIFIED INSPECT_POST_CLOSE_GATES RUN_ENDED
    REVIEWED_CALENDAR_NEXT_OPEN_REQUIRED MISSED_PREOPEN_TARGET_WINDOW PAPER_SESSION_NOT_ELIGIBLE
    PA_NATURAL_ROUNDTRIP_VERIFIED PA_MISSED_CLOSE_NO_BACKFILL WAITING_ENTRY_CLOSE
    WAITING_PROTECTIVE_EXIT PLAN_ENDED_UNFILLED REVIEW_TERMINAL_GATES REVIEW_REQUIRED
    OPERATOR_STOP END_OF_CAPTURE_WINDOW REVIEWED_WINDOW_ENDED CHECK_FAILED
    A_FINANCIAL_REPLAY_MATCHED A_REAL_MODEL_PROPOSALS_VERIFIED A_REAL_MODEL_PROPOSAL_EVIDENCE_REQUIRED
    A_CURRENT_AUTHORITY_VALID A_CURRENT_BINDING_PAUSED A_ACTUAL_RUNTIME_DATES_VERIFIED
    A_SESSION_CH_VERIFIED A_THREE_SESSION_PROJECTIONS_REQUIRED A_VERIFIED_RUNTIME_WINDOW_REQUIRED
    A_SCOPED_FEEDBACK_VERIFIED A_RUNTIME_FEEDBACK_PROJECTION_REQUIRED A_NO_SUPPORTED_CHANGE_STOPPED
    A_FEEDBACK_FINALIZATION_REQUIRED A_ACTIVE_SUCCESSOR_AUTHORITY_VERIFIED A_AUTHORIZED_SUCCESSOR_REQUIRED
    A_SUCCESSOR_VALIDATION_AND_EXPLICIT_HANDOFF_REQUIRED A_SUCCESSOR_VALIDATED_AND_SELECTED
    PA_FINANCIAL_REPLAY_MATCHED PA_CURRENT_CH_FEEDBACK_VERIFIED PA_CURRENT_RECONCILIATION_REQUIRED
    PA_TWO_REAL_MODEL_STAGES_VERIFIED PA_REAL_MODEL_STAGE_EVIDENCE_REQUIRED
    PA_NATURAL_ROUNDTRIP_EVIDENCE_REQUIRED PA_PUBLISHED_RECONCILIATION_REQUIRED
    QUALIFIED_PAPER_BINDING_REQUIRED A_RUN_NOT_FOUND
""".split())
WORKFLOW_STATES = {'OBSERVING', 'COMPLETED', 'WAITING', 'RUNNING', 'QUEUED', 'CANCELLED',
                   'PAUSED', 'BUDGET_EXHAUSTED', 'FAILED', 'APPROVED'}


def require_local(request: Request):
    local = {'127.0.0.1', '::1', 'localhost'}
    try:
        origin = urlsplit(request.headers['origin']).hostname if 'origin' in request.headers else None
        direct = (request.client is not None and request.client.host in {'127.0.0.1', '::1'}
                  and request.url.hostname in local and ('origin' not in request.headers or origin in local)
                  and not any(h.startswith('x-forwarded-') or h in {'forwarded', 'x-real-ip', 'via'}
                              for h in request.headers))
    except ValueError:
        direct = False
    if not direct:
        raise HTTPException(status_code=403, detail='Local observation only')


_read_lock = threading.Lock()


def _read(root, path):
    # Windows may deny os.replace even with FILE_SHARE_DELETE. Discover new
    # publications via directory entries, without opening the current target
    # on every refresh. Never take a lock on a watcher file or its directory.
    with _read_lock:
        if path.parent.resolve(strict=True) != path.parent or not path.is_relative_to(root):
            raise ValueError('Unsafe report')
        with os.scandir(path.parent) as entries:
            info = next((e.stat(follow_symlinks=False) for e in entries if e.name == path.name), None)
        if info is None:
            raise FileNotFoundError()
        return _publication(path, info.st_ino, info.st_mtime_ns, info.st_ctime_ns, info.st_size)


@lru_cache(maxsize=6)
def _publication(path, inode, modified, created, size):
    if path.resolve(strict=True) != path or not path.is_file() or size > MAX_BYTES:
        raise ValueError('Unsafe report')
    if path.name == 'paper-status.json' and any(path.with_suffix(s).exists() for s in ('.pending', '.new')):
        raise ValueError('Publication in progress')
    with path.open('rb') as source:
        raw = source.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError('Report too large')
    data = json.loads(raw.decode('utf-8-sig'))
    if not isinstance(data, dict):
        raise ValueError('Invalid report')
    return data


def _time(value):
    result = datetime.fromisoformat(value)
    if result.utcoffset() is None:
        raise ValueError('Missing time zone')
    return result


def _count(value):
    if type(value) is not int or not 0 <= value < 2**53:
        raise ValueError('Invalid counter')
    return value


def _amount(value):
    if not isinstance(value, str) or not re.fullmatch(r'[0-9]{1,14}(?:\.[0-9]{1,12})?', value):
        raise ValueError('Invalid amount')
    return value


def _process(script, pid, checked):
    if type(pid) is not int or not 0 < pid < 2**32:
        return 'UNKNOWN'
    try:
        process = psutil.Process(pid)
        command = process.cmdline()
        if (len(command) >= 3 and command[-1] == '--watch' and Path(command[-2]) == script
                and process.create_time() <= checked.timestamp() + 2 and process.is_running()):
            return 'RUNNING'
        return 'OFFLINE'
    except psutil.NoSuchProcess:
        return 'OFFLINE'
    except (OSError, psutil.Error):
        return 'UNKNOWN'


def _blank(flow, reason):
    fields = ('run_id workflow_state observed required checked_at next_close stop_before orders fills '
              'pending protections quantity reconciliations calls fee_upper_cny new_model_calls')
    return dict.fromkeys(fields.split()) | dict(flow=flow, state='UNAVAILABLE', observer='UNKNOWN',
                                               reason=reason, gates=[], progress='UNKNOWN',
                                               database='UNKNOWN', timeline=[], alert=None)


def _gates(flow, source):
    allowed = (A_GATES | {'a_successor_model_proposals', 'a_binding', 'a_run'}
               if flow == 'A' else PA_GATES)
    gates = {}
    for gate in source:
        name = gate['name']
        if name not in allowed or name in gates or gate['state'] not in {'PASS', 'WAIT', 'FAIL'}:
            raise ValueError('Invalid gate')
        gates[name] = gate
    return gates


def _complete(flow, gates, result, report):
    if any(g['state'] != 'PASS' for g in gates.values()):
        return False
    if flow == 'PA':
        if set(gates) != PA_GATES or result['reason'] != 'PA_NATURAL_ROUNDTRIP_VERIFIED':
            return False
        proof = gates['pa_actual_roundtrip']['evidence']
        finance = gates['pa_finance']['evidence']
        orders = [(o['source_type'], o['side']) for o in report['orders']]
        dates = [date.fromisoformat(d) for d in report['closed_dates']]
        return (orders[:1] == [('AGENT', 'BUY')] and set(orders[1:]) == {('PROTECTION', 'SELL')}
                and len(dates) >= 2 and dates == sorted(set(dates))
                and proof['linked_to_latest_cycle'] is True and
                proof['wall_clock_eligible_fills'] == proof['fill_count'] == result['fills'] >= 2
                and finance['fill_count'] == result['fills'] and result['reconciliations'] > 0
                and Decimal(_amount(finance['quantity'])) == Decimal(result['quantity'])
                == result['pending'] == result['protections'] == 0)
    expected = 'RUN_ENDED' if report['state'] == 'COMPLETED' else 'A_LOOP_VERIFIED'
    if not A_GATES.issubset(gates) or result['reason'] != expected:
        return False
    dates = gates['a_actual_dates']['evidence']
    projection = gates['a_session_projection']['evidence']
    if not (dates['clock_evidence'] == 'WALL_CLOCK_ONLY'
            and dates['verified_window_sessions'] == dates['required_sessions'] == 3
            and projection['verified'] == projection['required'] == 3 and result['observed'] == 3):
        return False
    action = gates['a_runtime_feedback']['evidence']['decision']['action']
    outcome = gates['a_loop_outcome']['reason']
    if action == 'OBSERVE':
        return (set(gates) == A_GATES and result['workflow_state'] == 'COMPLETED'
                and outcome == 'A_NO_SUPPORTED_CHANGE_STOPPED')
    return (action in {'FACTOR_SEARCH', 'COMBINATION'}
            and set(gates) == A_GATES | {'a_successor_model_proposals'}
            and outcome == 'A_SUCCESSOR_VALIDATED_AND_SELECTED'
            and gates['a_authority']['reason'] == 'A_ACTIVE_SUCCESSOR_AUTHORITY_VERIFIED')


def _inspect(root, flow, now):
    prefix, watch = ('a', 'paper_watch.py') if flow == 'A' else ('b', 'b_watch.py')
    directory = root / f'{prefix}-loop-1'
    report = _read(root, directory / 'paper-status.json')
    original = _read(root, directory / f'{prefix}-real.json')
    source = original if flow == 'A' else original['pa']
    run_id = str(UUID(report['run_id']))
    if (source['run_id'] != run_id or original['scope'] != 'OWNED_SYNTHETIC'
            or report['scope'] != SCOPES[flow] or report['live_qualified'] is not False
            or _count(report['new_model_calls']) != 0):
        return _blank(flow, 'EVIDENCE_MISMATCH')
    if flow == 'PA' and (not re.fullmatch('[a-f0-9]{64}', report['plan_hash'])
                         or report['plan_hash'] != source['plan']['plan_hash']
                         or report['approval'] != 'HUMAN_CONFIRMED' or source['verified'] is not True):
        return _blank(flow, 'EVIDENCE_MISMATCH')

    checked = _time(report['checked_at'])
    stop = _time(report['stop_before'])
    if checked > now + timedelta(minutes=1):
        return _blank(flow, 'EVIDENCE_MISMATCH')
    state = report['state']
    reason = report['reason'] if report['reason'] in REASONS else 'REVIEW_REQUIRED'
    result = _blank(flow, reason)
    attempts = original['attempts']
    fee = _amount(original['workflow_upper_cny'])
    if (not isinstance(attempts, list) or not attempts or
            sum(Decimal(_amount(a['cost_upper_cny'])) for a in attempts) != Decimal(fee)):
        return _blank(flow, 'EVIDENCE_MISMATCH')
    result.update(run_id=run_id, checked_at=checked.isoformat(), stop_before=stop.isoformat(),
                  new_model_calls=0, calls=len(attempts), fee_upper_cny=fee, observer='FINISHED')
    # The B observer can retain all previous measurements on stop/error.
    if state in {'STOPPED', 'ERROR', 'FAILED', 'CANCELLED', 'PAUSED', 'BUDGET_EXHAUSTED'}:
        if state == 'ERROR':
            result.update(state='ERROR', reason='CHECK_FAILED',
                          observer=_process(directory / watch, report.get('process'), checked))
        else:
            result['state'] = 'FAIL' if state == 'FAILED' else 'STOPPED'
        return result
    if state not in {'WAIT', 'PASS', 'FAIL', 'COMPLETED'}:
        raise ValueError('Unknown state')
    gates = _gates(flow, report['gates'])
    result['gates'] = [dict(name=name, state=g['state'],
                            reason=g['reason'] if g['reason'] in REASONS else 'REVIEW_REQUIRED')
                       for name, g in gates.items()]
    workflow = report.get('workflow_state')
    result['workflow_state'] = workflow if workflow in WORKFLOW_STATES else None
    if state == 'COMPLETED' and flow == 'A':
        # The early RUN_ENDED path omits session summaries, including order counts.
        result.update(workflow_state='COMPLETED', required=3,
                      observed=_count(gates['a_actual_dates']['evidence']['verified_window_sessions']))
    else:
        result.update(observed=_count(report['observed']), fills=_count(report['fills']))
        if flow == 'A':
            if (report['clock_evidence'] != 'WALL_CLOCK_ONLY' or report['real_alpha_qualified'] is not False
                    or report['required'] != 3 or result['observed'] > 3):
                return _blank(flow, 'EVIDENCE_MISMATCH')
            result.update(required=3, orders=_count(report['orders']))
        else:
            if not isinstance(report['orders'], list) or len(report['closed_dates']) != result['observed']:
                return _blank(flow, 'EVIDENCE_MISMATCH')
            result.update(orders=len(report['orders']), pending=_count(report['pending_count']),
                          protections=_count(report['protection_count']), quantity=_amount(report['quantity']),
                          reconciliations=_count(report['reconciliations']))
    if state in {'PASS', 'COMPLETED', 'WAIT'}:
        try:
            verify_dates(report, source, gates, result, now)
        except (ImportError, OSError, KeyError, TypeError, AttributeError, ValueError, IndexError, OverflowError):
            result.update(state='ERROR', reason='EVIDENCE_INCOMPLETE', progress='REVIEW',
                          alert='DATE_EVIDENCE_INVALID', timeline=[], gates=[], observer='UNKNOWN')
            return result
    if state in {'PASS', 'COMPLETED'}:
        if not _complete(flow, gates, result, report):
            result.update(state='ERROR', reason='EVIDENCE_INCOMPLETE')
        else:
            result.update(state='PASS')
    elif state == 'FAIL' or any(g['state'] == 'FAIL' for g in gates.values()):
        result['state'] = 'FAIL'
    elif not gates:
        result.update(state='ERROR', reason='EVIDENCE_INCOMPLETE')
    else:
        result['state'] = 'WAIT'
        target = _time(report['next_close']) if report.get('next_close') else None
        if target:
            if target >= stop:
                return _blank(flow, 'EVIDENCE_MISMATCH')
            result['next_close'] = target.isoformat()
        if target or (reason == 'INSPECT_POST_CLOSE_GATES' and workflow in {'RUNNING', 'WAITING', 'QUEUED'}):
            observer = _process(directory / watch, report.get('process'), checked)
            if now >= stop or (observer == 'RUNNING' and now > (target or checked) + timedelta(minutes=16)):
                observer = 'OVERDUE'
            result['observer'] = observer
    return result


@lru_cache(maxsize=1)
def _calendar():
    from scripts.register_sse_calendar import reference_calendar
    return reference_calendar()


def _database(root, result, now):
    # Never open a database connection in the preview. Only a fresh, run-specific
    # receipt from the optional external probe can attest to connectivity.
    fallback = 'EVIDENCE_ONLY' if result['gates'] else 'UNKNOWN'
    directory = root / ('a-loop-1' if result['flow'] == 'A' else 'b-loop-1')
    try:
        probe = _read(root, directory/'database-status.json')
        if (result['run_id'] and probe['flow'] == result['flow'] and probe['run_id'] == result['run_id']
                and probe['scope'] == 'SYNTHETIC_PAPER_ONLY'
                and probe['state'] in {'REACHABLE', 'UNREACHABLE'}
                and 0 <= (now - _time(probe['checked_at'])).total_seconds() <= 120):
            return probe['state']
    except (OSError, ValueError, TypeError, KeyError, RuntimeError, OverflowError):
        pass
    return fallback


def snapshot():
    now = datetime.now(timezone.utc)
    root = Path(os.environ.get('XUNTRADE_ACCEPTANCE_ROOT') or DEFAULT_ROOT)
    flows = []
    for flow in SCOPES:
        try:
            result = _inspect(root, flow, now)
            result['progress'] = progress(result, now)
            result['database'] = _database(root, result, now)
            flows.append(result)
        except FileNotFoundError:
            flows.append(_blank(flow, 'EVIDENCE_MISSING'))
        except (OSError, ValueError, TypeError, KeyError, AttributeError, RuntimeError, OverflowError):
            flows.append(_blank(flow, 'EVIDENCE_INVALID'))
    try:
        from scripts.register_sse_calendar import horizon
        calendar = horizon(_calendar(), now)
    except (ImportError, OSError, ValueError, TypeError, KeyError, IndexError):
        calendar = dict(state='UNKNOWN', version=None, remaining=None, required=59, expires=None, holdout_end=None)
    return dict(checked_at=now.isoformat(), read_only=True, calendar=calendar, flows=flows)
