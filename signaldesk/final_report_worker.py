"""One bounded read-only final report, independent of collector rotation.

Only this disposable report process is subject to the hard deadline watchdog.
It owns neither night.lock nor the collector's stop/status files.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import sqlite3
import threading
import time

from .atomic_status import atomic_json
from .instance import InstanceLock
from .atomic_files import atomic_write_text as _atomic_write
from .night_report import build_report, open_readonly

REQUEST='final_report_request.json'
STATUS='final_report_status.json'
STOP='final_report.stop.request'


def _background_report(kernel=None):
    """Best-effort Windows background I/O in this disposable process only."""
    import ctypes
    try:
        if kernel is None:
            if os.name!='nt':
                return False
            kernel=ctypes.WinDLL('kernel32',use_last_error=True)
        kernel.GetCurrentProcess.restype=ctypes.c_void_p
        kernel.SetPriorityClass.argtypes=[ctypes.c_void_p,ctypes.c_uint32]
        kernel.SetPriorityClass.restype=ctypes.c_int
        return bool(kernel.SetPriorityClass(kernel.GetCurrentProcess(),0x00100000))
    except (OSError,AttributeError):
        return False


def load_request(folder):
    path=Path(folder)/REQUEST
    if path.stat().st_size>128_000:
        raise ValueError('Report request is too large')
    value=json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(value,dict) or not isinstance(value.get('status'),dict):
        raise ValueError('Quote-only report request required')
    status=value['status']
    stamp=value.get('requested_at')
    if (not isinstance(value.get('request_key'),str) or not 1<=len(value['request_key'])<=128
            or status.get('runtime_id')!=value['request_key']
            or type(stamp) not in (int,float) or not math.isfinite(stamp) or stamp<0
            or type(value.get('collector_pid')) is not int or value['collector_pid']<=0
            or status.get('pid')!=value['collector_pid'] or type(status.get('pid')) is not int
            or type(status.get('max_orders')) is not int or status['max_orders']!=0
            or status.get('quotes_enabled') is not True or status.get('external_source') is not None
            or status.get('mode')!='DEMO ONLY'
            or status.get('state') not in ('finished','failed','auth_required')):
        raise ValueError('Quote-only report request required')
    try:
        finished=datetime.fromisoformat(status['at_utc'].replace('Z','+00:00'))
        if finished.tzinfo is None or not math.isfinite(finished.timestamp()):raise ValueError()
    except (ValueError,TypeError,KeyError,AttributeError,OverflowError):
        raise ValueError('Dated completed collector status required') from None
    return value


def health(folder,request_key,state,started_at,*,code=None,report_asof=None,segment_finished_at=None):
    value=dict(at_utc=datetime.now(timezone.utc).isoformat(),state=state,
               request_key=request_key,started_at=started_at,pid=os.getpid(),
               read_only=True,error_code=code,report_asof=report_asof,
               segment_finished_at=segment_finished_at,report_scope='FULL_HISTORY_AT_WORKER_SNAPSHOT')
    atomic_json(Path(folder)/STATUS,value)
    return value


class _Budget:
    """Interrupt SQL promptly; bound Python-only stages in this report process."""
    def __init__(self,db,folder,key,started,seconds,*,clock=None,force_exit=None):
        self.db,self.folder,self.key,self.started=db,Path(folder),key,started
        self.clock=clock or time.monotonic
        self.expires=self.clock()+seconds
        self.force_exit=force_exit or os._exit
        self.done=threading.Event()
        self.reason=None
        self.report_asof=None
        self.segment_finished_at=None
        self.thread=threading.Thread(target=self._watch,name='report-budget',daemon=True)

    def cancelled(self):
        if self.reason is None:
            if (self.folder/STOP).exists():self.reason='stopped'
            elif self.clock()>=self.expires:self.reason='timed_out'
        return self.reason is not None

    def sql_cancelled(self):
        # _watch checks the stop flag every 100 ms and interrupts SQL. A full
        # archive scan must not open the same flag file millions of times.
        if self.reason is None and self.clock()>=self.expires:
            self.cancelled()
        return int(self.reason is not None)

    def _watch(self):
        while not self.done.wait(.1):
            if self.cancelled():
                self.db.interrupt()
                if not self.done.wait(2):
                    # The source is read-only and report.md is replaced only
                    # after a complete build. Never terminate the collector.
                    try:
                        health(self.folder,self.key,self.reason,self.started,
                               code='REPORT_STOPPED' if self.reason=='stopped' else 'REPORT_BUDGET_EXCEEDED',
                               report_asof=self.report_asof,segment_finished_at=self.segment_finished_at)
                    finally:
                        self.force_exit(0 if self.reason=='stopped' else 124)
                return

    def start(self):
        self.thread.start()

    def close(self):
        self.done.set()
        self.thread.join(timeout=1)


def run_report(folder,*,budget_seconds=900,builder=None):
    if type(budget_seconds) not in (int,float) or not math.isfinite(budget_seconds) or not 0<budget_seconds<=900:
        raise ValueError('A positive report budget up to fifteen minutes is required')
    folder=Path(folder).resolve()
    request=load_request(folder)
    key=request['request_key']
    lock=InstanceLock(folder/'final_report.lock')
    if not lock.acquire():return 3
    db=guard=None
    started=time.time()
    report_asof=None
    finished_at=request['status']['at_utc']
    try:
        if (folder/STOP).exists():
            health(folder,key,'stopped',started,code='REPORT_STOPPED',segment_finished_at=finished_at);return 0
        health(folder,key,'building',started,segment_finished_at=finished_at)
        db=open_readonly(folder/'analysis.sqlite3')
        guard=_Budget(db,folder,key,started,budget_seconds)
        guard.segment_finished_at=finished_at
        db.set_progress_handler(guard.sql_cancelled,1000)
        guard.start()
        db.execute('BEGIN')
        db.execute('SELECT name FROM sqlite_master LIMIT 1').fetchone()  # Pin the read snapshot.
        report_asof=time.time()
        guard.report_asof=report_asof
        health(folder,key,'building',started,report_asof=report_asof,segment_finished_at=finished_at)
        text=(builder or build_report)(db,now=report_asof,status=request['status'])
        db.rollback()  # Release the WAL snapshot before writing the artifact.
        if guard.cancelled():raise sqlite3.OperationalError('report cancelled')
        text=('> Общая история БД на read-only снимок отчётного worker: '
              +datetime.fromtimestamp(report_asof,timezone.utc).isoformat()
              +'. Завершение предыдущего сегмента коллектора: '+finished_at
              +'. Это не снимок БД на момент завершения сегмента.\n\n'+text)
        _atomic_write(folder/'report.md',text)
        health(folder,key,'completed',started,report_asof=report_asof,segment_finished_at=finished_at)
        return 0
    except Exception:
        state=guard.reason if guard and guard.reason else 'failed'
        code={'stopped':'REPORT_STOPPED','timed_out':'REPORT_BUDGET_EXCEEDED'}.get(state,'REPORT_UNAVAILABLE')
        health(folder,key,state,started,code=code,report_asof=report_asof,segment_finished_at=finished_at)
        return 0 if state=='stopped' else 1
    finally:
        if guard is not None:guard.close()
        if db is not None:db.close()
        lock.close()


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--folder',type=Path,required=True)
    parser.add_argument('--budget-seconds',type=int,default=900)
    args=parser.parse_args(argv)
    if not 1<=args.budget_seconds<=900:parser.error('Report budget must be 1..900 seconds')
    try:return run_report(args.folder,budget_seconds=args.budget_seconds)
    except (OSError,ValueError,TypeError):return 2


if __name__=='__main__':
    _background_report()
    raise SystemExit(main())
