"""Read-only DEMO observability. This module never grants order permissions."""
from __future__ import annotations

from datetime import datetime
import json
import math
import os
import subprocess
from pathlib import Path
import time

MAX_BYTES = 32768
FRESH_SECONDS = 45


def current_process_created_at():
    """Native process birth time, without shell calls or command-line logging."""
    if os.name != 'nt':
        return None
    try:
        import ctypes
        from ctypes import wintypes
        api = ctypes.WinDLL('kernel32', use_last_error=True)
        api.GetCurrentProcess.restype = wintypes.HANDLE
        api.GetProcessTimes.argtypes = [wintypes.HANDLE] + [ctypes.POINTER(wintypes.FILETIME)] * 4
        api.GetProcessTimes.restype = wintypes.BOOL
        creation, exited, kernel, user = (wintypes.FILETIME() for _ in range(4))
        if not api.GetProcessTimes(api.GetCurrentProcess(), ctypes.byref(creation),
                                  ctypes.byref(exited), ctypes.byref(kernel), ctypes.byref(user)):
            return None
        return ((creation.dwHighDateTime << 32) | creation.dwLowDateTime) / 10_000_000 - 11644473600
    except (OSError, ValueError, AttributeError):
        return None


def _read(path):
    with path.open('rb') as stream:
        raw = stream.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError('Oversized execution status')
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError('Invalid execution status')
    return value


def _number(value):
    return type(value) in (int, float) and math.isfinite(value)


def _stamp(value):
    result = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if result.tzinfo is None:
        raise ValueError('Execution timestamp must include timezone')
    return result.timestamp()


def _source(path):
    path = Path(path).resolve()
    return path if path.name == 'analysis.sqlite3' else path / 'analysis.sqlite3'


def _owned_folder(value, root):
    if not isinstance(value, str) or not Path(value).is_absolute():
        raise ValueError('Absolute execution folder required')
    path = Path(value)
    resolved = path.resolve()
    if path != resolved or not any(resolved.is_relative_to(root / part) for part in ('analysis', 'sessions')):
        raise ValueError('Execution folder is outside the data root or redirected')
    return resolved


def _identity(info, record, status, folder, started):
    """Creation time plus exact argv prevent a reused PID appearing as DEMO."""
    created = info.get('created_ts')
    recorded = status.get('process_started_at')
    if (not _number(created) or not _number(recorded) or abs(created - recorded) > .01
            or not started - 2 <= created <= started + 30):
        return False
    if info.get('pid') != status['pid']:
        return False
    executable = info.get('executable')
    if not isinstance(executable, str) or Path(executable).name.lower() not in ('python.exe', 'pythonw.exe', 'python', 'python3'):
        return False
    args = info.get('argv')
    if args is None:
        from .continuous_analysis import windows_argv
        args = windows_argv(info.get('command_line'))
    if not isinstance(args, list) or not all(isinstance(item, str) for item in args):
        return False
    if args.count('-m') != 1:
        return False
    module_index = args.index('-m')
    # A '-m' passed to a script or python -c is not the Python module entrypoint.
    index = 1
    while index < module_index:
        if args[index] in ('-u', '-B', '-E', '-s'):
            index += 1
        elif args[index] == '-X' and index + 1 < module_index and args[index + 1] == 'utf8':
            index += 2
        else:
            return False

    def option(flag):
        if args.count(flag) != 1:
            return None
        index = args.index(flag) + 1
        return args[index] if index < len(args) else None

    if (option('-m') != 'signaldesk.night' or args.count('--allow-demo-orders') != 1
            or any(flag in args for flag in ('--reset-risk', '--restart-progression', '--stop'))):
        return False
    if option('--folder') is None or Path(option('--folder')).resolve() != folder:
        return False
    source = option('--execution-source')
    if source is None or _source(source) != _source(record['execution_source']):
        return False
    try:
        if int(option('--max-trades')) != record['max_trades']:
            return False
        parsed_deadline = float(option('--deadline'))
        if not math.isfinite(parsed_deadline) or abs(parsed_deadline - record['deadline_utc']) > .01:
            return False
    except (ValueError, TypeError):
        return False
    return True


def snapshot(root, now=None, *, process_probe=None):
    root = Path(root).resolve()
    now = time.time() if now is None else now
    if not _number(now) or now <= 0:
        raise ValueError('Positive finite observation time required')
    result = dict(state='not_configured', reason='NO_DEMO_SESSION', requested_enabled=False,
                  active=False, process_alive=None, account_verified=None,
                  opened_deals_known=False, opened_deals_count=None,
                  status_age_seconds=None, deadline_utc=None, monitoring_only=True)
    pointer = root / 'active_demo_session.json'
    if not pointer.exists():
        return result
    try:
        if pointer.resolve() != pointer:
            raise ValueError('Execution pointer redirected')
        record = _read(pointer)
        if type(record.get('trading_enabled')) is not bool:
            raise ValueError('Explicit execution intent required')
        result['requested_enabled'] = record['trading_enabled']
        if not record['trading_enabled']:
            return dict(result, state='disabled', reason='DEMO_DISABLED')
        if record.get('mode') != 'GUARDED_DEMO_AUTOTRADE':
            raise ValueError('Unknown execution mode')
        folder = _owned_folder(record.get('folder'), root)
        source = _owned_folder(str(_source(record['execution_source']).parent), root)
        if source == folder:
            raise ValueError('Execution and quote source must be separate')
        started = _stamp(record['resumed_at'])
        deadline = record.get('deadline_utc')
        if (not _number(deadline) or not started < deadline <= started + 12 * 3600 + 1
                or type(record.get('max_trades')) is not int or not 1 <= record['max_trades'] <= 100):
            raise ValueError('Invalid bounded execution session')
        result['deadline_utc'] = deadline
        if now >= deadline:
            return dict(result, state='expired', reason='DEMO_DEADLINE_EXPIRED')
        if started > now + 5:
            return dict(result, state='unverified', reason='DEMO_CLOCK_SKEW')
        status_path = folder / 'status.json'
        if status_path.resolve() != status_path:
            raise ValueError('Execution status redirected')
        status = _read(status_path)
        at = _stamp(status['at_utc'])
        age = now - at
        result['status_age_seconds'] = age
        if not -5 <= age <= FRESH_SECONDS or at < started - 2:
            return dict(result, state='stale', reason='DEMO_STATUS_STALE_OR_CLOCK_SKEW')
        if (status.get('mode') != 'DEMO ONLY' or status.get('quote_source_mode') != 'external_read_only'
                or type(status.get('max_orders')) is not int or status['max_orders'] != record['max_trades']
                or not _number(status.get('deadline_utc')) or abs(status['deadline_utc'] - deadline) > .01
                or _source(status['external_source']) != _source(record['execution_source'])
                or status.get('execution', {}).get('require_confirmed_telegram') is not True):
            raise ValueError('Execution status binding mismatch')
        pid = status.get('pid')
        if (type(pid) is not int or pid <= 0 or type(record.get('executor_pid')) is not int
                or record['executor_pid'] != pid):
            raise ValueError('Execution PID binding missing')
        if process_probe is None:
            from .continuous_analysis import inspect_windows_process
            process_probe = inspect_windows_process
        try:
            info = process_probe(pid)
        except ProcessLookupError:
            return dict(result, state='stopped', reason='DEMO_PROCESS_NOT_RUNNING', process_alive=False)
        if not _identity(info, record, status, folder, started):
            return dict(result, state='unverified', reason='DEMO_PROCESS_IDENTITY_MISMATCH')
        result['process_alive'] = True
        state = status.get('state')
        if state in ('finished', 'failed', 'auth_required'):
            return dict(result, state=state, reason='DEMO_EXECUTOR_NOT_READY')
        if state != 'authenticated':
            return dict(result, state='waiting_connection', reason='DEMO_CONNECTION_NOT_AUTHENTICATED')
        result['account_verified'] = status.get('demo_balance_verified') is True
        known = status.get('opened_deals_known') is True
        count = status.get('opened_deals_count')
        result['opened_deals_known'] = known and type(count) is int and count >= 0
        result['opened_deals_count'] = count if result['opened_deals_known'] else None
        if status.get('trading_halted') is not False:
            return dict(result, state='halted', reason='DEMO_TRADING_HALTED_OR_UNVERIFIED')
        if not result['account_verified'] or not result['opened_deals_known']:
            return dict(result, state='waiting_account', reason='DEMO_ACCOUNT_NOT_CONFIRMED')
        return dict(result, state='running', reason='DEMO_GUARDED_EXECUTOR_RUNNING', active=True)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError, subprocess.SubprocessError):
        return dict(result, state='unverified', reason='DEMO_STATUS_UNVERIFIABLE')
