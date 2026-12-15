"""Supervise quote-only research, calendar analysis and Telegram continuously.

No order-enabling switch is accepted. Each child has a bounded run, while the
supervisor renews research until the explicit stop file is written.
"""
from __future__ import annotations

import argparse
import ctypes
from datetime import datetime, timezone
import io
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time

from .instance import InstanceLock
from .atomic_status import atomic_json
from .telegram_notify import data_folder


def inspect_windows_process(pid):
    """Read one process identity; never expose its command line in status/logs."""
    if os.name!='nt' or type(pid) is not int or pid<=0:
        raise ValueError('Windows process identity required')
    script = """[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
$taskProcess = Get-CimInstance Win32_Process -Filter 'ProcessId = PID_VALUE'
if ($null -eq $taskProcess) { exit 3 }
[ordered]@{pid=$taskProcess.ProcessId; executable=$taskProcess.ExecutablePath;
command_line=$taskProcess.CommandLine; created_at=$taskProcess.CreationDate.ToUniversalTime().ToString('o')} | ConvertTo-Json -Compress
""".replace('PID_VALUE',str(pid))
    result=subprocess.run(['powershell.exe','-NoProfile','-NonInteractive','-Command',script],
        stdin=subprocess.DEVNULL,capture_output=True,text=True,encoding='utf-8',timeout=8,
        creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
    if result.returncode==3:
        raise ProcessLookupError('Recorded process is no longer present')
    if result.returncode or len(result.stdout)>64000:
        raise ValueError('Process identity unavailable')
    info=json.loads(result.stdout)
    info['created_ts']=datetime.fromisoformat(info['created_at'].replace('Z','+00:00')).timestamp()
    return info


def windows_argv(command_line):
    if not isinstance(command_line,str) or not command_line or len(command_line)>32768 or os.name!='nt':
        raise ValueError('Windows command line required')
    count=ctypes.c_int()
    parser=ctypes.windll.shell32.CommandLineToArgvW
    parser.argtypes=[ctypes.c_wchar_p,ctypes.POINTER(ctypes.c_int)]
    parser.restype=ctypes.POINTER(ctypes.c_wchar_p)
    args=parser(command_line,ctypes.byref(count))
    if not args:
        raise ValueError('Process command line could not be parsed')
    try:
        return [args[index] for index in range(count.value)]
    finally:
        release=ctypes.windll.kernel32.LocalFree
        release.argtypes=[ctypes.c_void_p]
        release.restype=ctypes.c_void_p
        release(ctypes.cast(args,ctypes.c_void_p))


def identity_matches(info, name, started, har, folder, python, root=None):
    """Require exact source/module/executable and a non-reused creation time."""
    if (type(started) not in (int,float) or not math.isfinite(started) or
            type(info.get('created_ts')) not in (int,float) or
            not math.isfinite(info['created_ts']) or abs(info['created_ts']-started)>5 or
            Path(info.get('executable','')).resolve()!=Path(python).resolve()):
        return False
    args=windows_argv(info.get('command_line'))
    def option(flag):
        if args.count(flag)!=1:
            return None
        position=args.index(flag)
        return args[position+1] if position+1<len(args) else None
    if option('-m')!={'quotes':'signaldesk.night','telegram':'signaldesk.telegram_notify',
                     'calendar':'signaldesk.calendar_worker','report':'signaldesk.final_report_worker',
                     'learning':'signaldesk.learning_worker','archive':'signaldesk.archive_audit',
                     'evaluation':'signaldesk.shadow_evaluation','operations':'signaldesk.operations',
                     'telegram_analytics':'signaldesk.telegram_analytics','strategies':'signaldesk.strategy_lab',
                     'control':'signaldesk.telegram_control'}[name]:
        return False
    source=option('--source' if name=='calendar' else '--folder')
    if source is None or Path(source).resolve()!=Path(folder).resolve():
        return False
    if name in ('telegram_analytics','control') and root is not None:
        value=option('--root')
        if value is None or Path(value).resolve()!=Path(root).resolve():return False
    if any(flag in args for flag in ('--allow-demo-orders','--progressive','--reset-risk','--restart-progression','--stop')):
        return False
    if name=='quotes':
        value=option('--har')
        if option('--max-trades')!='0' or value is None or Path(value).resolve()!=Path(har).resolve():
            return False
    if name=='report':
        budget=option('--budget-seconds')
        if budget is None or not budget.isdecimal() or not 1<=int(budget)<=900:
            return False
    return True


class WindowsProcess:
    """Attach with read/wait rights only; no terminate or other mutation API."""
    def __init__(self,pid,created_ts):
        from ctypes import wintypes
        if os.name!='nt':
            raise ValueError('Windows process handle required')
        self.pid=pid;self.returncode=None
        self.api=ctypes.WinDLL('kernel32',use_last_error=True)
        self.api.OpenProcess.argtypes=[wintypes.DWORD,wintypes.BOOL,wintypes.DWORD]
        self.api.OpenProcess.restype=wintypes.HANDLE
        self.api.CloseHandle.argtypes=[wintypes.HANDLE]
        self.api.GetProcessTimes.argtypes=[wintypes.HANDLE]+[ctypes.POINTER(wintypes.FILETIME)]*4
        self.api.GetExitCodeProcess.argtypes=[wintypes.HANDLE,ctypes.POINTER(wintypes.DWORD)]
        self.api.WaitForSingleObject.argtypes=[wintypes.HANDLE,wintypes.DWORD]
        self.api.WaitForSingleObject.restype=wintypes.DWORD
        self.handle=self.api.OpenProcess(0x00100000|0x1000,False,pid)  # SYNCHRONIZE + QUERY_LIMITED_INFORMATION
        if not self.handle:
            raise OSError('Read-only process handle unavailable')
        creation,exit_time,kernel,user=(wintypes.FILETIME() for _ in range(4))
        if not self.api.GetProcessTimes(self.handle,ctypes.byref(creation),ctypes.byref(exit_time),ctypes.byref(kernel),ctypes.byref(user)):
            self.close();raise OSError('Process creation time unavailable')
        actual=((creation.dwHighDateTime<<32)|creation.dwLowDateTime)/10_000_000-11644473600
        if abs(actual-created_ts)>1:
            self.close();raise ValueError('Process identity changed during adoption')

    def poll(self):
        from ctypes import wintypes
        if self.returncode is not None:
            return self.returncode
        waited=self.api.WaitForSingleObject(self.handle,0)
        if waited==258:
            return None
        if waited!=0:
            raise OSError('Process wait state unavailable')
        code=wintypes.DWORD()
        if not self.api.GetExitCodeProcess(self.handle,ctypes.byref(code)):
            raise OSError('Process exit state unavailable')
        self.returncode=code.value
        return self.returncode

    def wait(self,timeout):
        if self.api.WaitForSingleObject(self.handle,max(0,int(timeout*1000)))==258:
            raise subprocess.TimeoutExpired('adopted-analysis-child',timeout)
        return self.poll()

    def close(self):
        if getattr(self,'handle',None):
            self.api.CloseHandle(self.handle);self.handle=None


def child_commands(har, folder, now, *, python=None, segment_seconds=43200, learning_enabled=False,
                   validation_enabled=False,notify_telegram=False,root=None):
    if type(segment_seconds) is not int or not 60<=segment_seconds<=43200:
        raise ValueError('Research segments must last between one minute and twelve hours')
    prefix = [python or sys.executable,'-u','-B','-X','utf8','-E','-s','-m']
    deadline = now+segment_seconds
    if any(type(value) is not bool for value in (learning_enabled,validation_enabled,notify_telegram)):
        raise ValueError('Feature settings must be boolean')
    commands = {
        'quotes':prefix+['signaldesk.night','--har',str(har),'--folder',str(folder),
            '--deadline',str(deadline),'--max-trades','0','--min-payout','92','--defer-final-report'],
        'telegram':prefix+['signaldesk.telegram_notify','--folder',str(folder),
            '--duration',str(segment_seconds)],
        'calendar':prefix+['signaldesk.calendar_worker','--source',str(folder),
            '--deadline',str(deadline)],
    }
    if learning_enabled:
        commands['learning']=prefix+['signaldesk.learning_worker','--folder',str(folder),
            '--batch-size','512','--deadline',str(deadline)]
    if validation_enabled:
        root_args=['--root',str(root)] if root is not None else []
        commands['telegram_analytics']=prefix+['signaldesk.telegram_analytics','--folder',str(folder),
            '--deadline',str(deadline)]+root_args
        commands['strategies']=prefix+['signaldesk.strategy_lab','--folder',str(folder),
            '--deadline',str(deadline)]
        commands['control']=prefix+['signaldesk.telegram_control','--folder',str(folder),
            '--deadline',str(deadline)]+root_args
        commands['archive']=prefix+['signaldesk.archive_audit','--folder',str(folder),
            '--batch-size','512','--deadline',str(deadline)]
        commands['evaluation']=prefix+['signaldesk.shadow_evaluation','--folder',str(folder),
            '--deadline',str(deadline)]
        commands['operations']=prefix+['signaldesk.operations','--folder',str(folder),
            '--deadline',str(deadline)]+(['--notify-telegram'] if notify_telegram else [])
    return commands


def learning_config(root):
    path=Path(root)/'learning_config.json'
    try:
        if path.stat().st_size>4096:
            raise ValueError('Learning configuration is too large')
        value=json.loads(path.read_text(encoding='utf-8'))
    except FileNotFoundError:
        return False
    if (not isinstance(value,dict) or type(value.get('schema_version')) is not int or value.get('schema_version')!=1
            or type(value.get('enabled')) is not bool or value.get('mode')!='SHADOW_ONLY'):
        raise ValueError('Learning configuration must specify SHADOW_ONLY and a boolean enabled')
    return value['enabled']


def validation_config(root):
    path=Path(root)/'validation_config.json'
    try:
        if path.stat().st_size>4096:raise ValueError('Validation config too large')
        value=json.loads(path.read_text(encoding='utf-8'))
    except FileNotFoundError:
        return dict(enabled=False,notify_telegram=False)
    if (not isinstance(value,dict) or type(value.get('schema_version')) is not int
            or value['schema_version']!=1 or value.get('mode')!='ANALYSIS_ONLY'
            or type(value.get('enabled')) is not bool or type(value.get('notify_telegram')) is not bool):
        raise ValueError('Validation config must be explicit analysis-only booleans')
    return dict(enabled=value['enabled'],notify_telegram=value['notify_telegram'])


class Supervisor:
    def __init__(self, har, folder, root, *, popen=None, clock=None,adopt_current=False,
                 inspector=None,adopter=None,learning_enabled=False,validation_enabled=False,notify_telegram=False):
        if any(type(value) is not bool for value in (learning_enabled,validation_enabled,notify_telegram)):
            raise ValueError('Feature settings must be boolean')
        self.learning_enabled=learning_enabled
        self.validation_enabled,self.notify_telegram=validation_enabled,notify_telegram
        self.service_names=(('quotes','telegram','calendar')+(('learning',) if learning_enabled else ())
                            +(('telegram_analytics','strategies','control','archive','evaluation','operations')
                              if validation_enabled else ()))
        self.har,self.folder,self.root = Path(har).resolve(),Path(folder).resolve(),Path(root).resolve()
        self.popen,self.clock = popen or subprocess.Popen,clock or time.time
        self.children = {}
        self.stop = self.root/'continuous.stop.request'
        self.started = self.clock()
        self.workspace = Path(__file__).resolve().parent.parent
        self.segment = 43200
        self.auth_fingerprint = None
        self.adoption_blocked = {}
        self.report_child=None
        self.report_blocked=None
        self.inspector,self.adopter = inspector or inspect_windows_process,adopter or WindowsProcess
        if adopt_current:
            self._adopt_saved()

    def _har_fingerprint(self):
        try:
            stat=self.har.stat()
            return [stat.st_mtime_ns,stat.st_size]
        except OSError:
            return None

    def _adopt_saved(self):
        path=self.root/'continuous_status.json'
        try:
            if path.stat().st_size>64000:
                raise ValueError()
            saved=json.loads(path.read_text(encoding='utf-8'))
            if (saved.get('mode')!='CONTINUOUS_ANALYSIS_ONLY' or saved.get('trading_enabled') is not False or
                    Path(saved.get('source_folder','')).resolve()!=self.folder):
                raise ValueError()
            services=saved['services']
            if not isinstance(services,dict) or any(
                    not isinstance(services.get(name,{}),dict)
                    for name in self.service_names):
                raise ValueError()
        except (OSError,ValueError,TypeError,KeyError,AttributeError):
            raise ValueError('No matching continuous analysis state to adopt') from None
        old_start=saved.get('started_at')
        if type(old_start) in (int,float) and math.isfinite(old_start) and old_start<=self.started:
            self.started=old_start
        for name in self.service_names:
            record=services.get(name,{})
            if name=='quotes' and record.get('state')=='auth_required':
                self.auth_fingerprint=record.get('auth_har_fingerprint')
            pid=record.get('pid')
            if pid is None:
                retry=record.get('retry_at')
                if (record.get('state') in ('retry_wait','start_failed') and
                        type(retry) in (int,float) and math.isfinite(retry)):
                    out,err=io.BytesIO(),io.BytesIO();out.close();err.close()
                    self.children[name]=dict(process=None,started=record.get('started_at',self.clock()),
                        stdout=out,stderr=err,closed=True,failures=record.get('failures',1),retry_at=retry,
                        har_fingerprint=self._har_fingerprint())
                continue
            try:
                if type(pid) is not int or pid<=0:
                    raise ValueError()
                info=self.inspector(pid)
                if info.get('pid')!=pid or not identity_matches(info,name,record.get('started_at'),
                        self.har,self.folder,sys.executable,root=self.root):
                    raise ValueError()
                process=self.adopter(pid,info['created_ts'])
                self.children[name]=dict(process=process,started=record['started_at'],stdout=io.BytesIO(),
                    stderr=io.BytesIO(),failures=0,adopted=True,
                    har_fingerprint=record.get('auth_har_fingerprint',self._har_fingerprint()))
            except ProcessLookupError:
                # The inspector positively established that the old PID is
                # absent. Renew this service on the next tick as after an exit.
                continue
            except (OSError,ValueError,TypeError,KeyError,subprocess.SubprocessError):
                # Never create another collector above an unverified old PID.
                self.adoption_blocked[name]=dict(state='adoption_unverified',pid=pid)
        report=saved.get('reporting',{})
        if isinstance(report,dict) and report.get('pid') is not None:
            try:
                pid=report['pid']
                info=self.inspector(pid)
                if type(pid) is not int or info.get('pid')!=pid or not identity_matches(
                        info,'report',report.get('started_at'),self.har,self.folder,sys.executable):
                    raise ValueError()
                self.report_child=dict(process=self.adopter(pid,info['created_ts']),
                    started=report['started_at'],request_key=report.get('request_key'),
                    stdout=io.BytesIO(),stderr=io.BytesIO())
            except ProcessLookupError:
                pass
            except (OSError,ValueError,TypeError,KeyError,subprocess.SubprocessError):
                self.report_blocked=dict(state='adoption_unverified',pid=report.get('pid'))

    def _tick_report(self,now):
        """The report has its own lifecycle; it never gates collector renewal."""
        from .final_report_worker import load_request,STATUS,STOP
        if self.report_blocked is not None:return dict(self.report_blocked)
        state=self.report_child
        if state is not None:
            process=state['process']
            code=process.poll()
            if code is None:
                return dict(state='running',pid=process.pid,started_at=state['started'],
                            request_key=state['request_key'],read_only=True)
            for name in ('stdout','stderr'):state[name].close()
            if hasattr(process,'close'):process.close()
            self.report_child=None
        try:
            request=load_request(self.folder)
        except FileNotFoundError:
            return dict(state='idle',read_only=True)
        except (OSError,ValueError,TypeError,KeyError):
            return dict(state='unavailable',error_code='REPORT_REQUEST_UNAVAILABLE',read_only=True)
        key=request['request_key']
        try:
            saved=json.loads((self.folder/STATUS).read_text(encoding='utf-8'))
            if saved.get('request_key')==key and saved.get('state') in ('completed','failed','timed_out','stopped'):
                return dict(state=saved['state'],request_key=key,error_code=saved.get('error_code'),read_only=True)
            if saved.get('request_key')==key and saved.get('state') in ('claimed','building') and state is None:
                # Missing ownership after a crash is not permission to build
                # the same large report again. A live worker can finish and
                # publish its terminal status; otherwise the next segment wins.
                return dict(state='pending_unverified',request_key=key,
                            error_code='REPORT_CLAIM_UNVERIFIED',read_only=True)
        except (OSError,ValueError,TypeError,AttributeError):
            pass
        if state is not None and state['request_key']==key:
            # A crash before publishing a result is also a terminal attempt.
            # Persist it so the next supervisor tick/restart cannot loop builds.
            from .final_report_worker import health
            health(self.folder,key,'failed',state['started'],code='REPORT_EXIT_WITHOUT_RESULT')
            return dict(state='failed',request_key=key,exit_code=code,
                        error_code='REPORT_EXIT_WITHOUT_RESULT',read_only=True)
        if (self.folder/STOP).exists():return dict(state='paused_by_stop_request',read_only=True)
        quote=self.children.get('quotes')
        if quote and quote.get('process') and quote['process'].poll() is None:
            current=self._quote_status(quote)
            if current and current.get('runtime_id')==key:
                return dict(state='waiting_for_collector_exit',request_key=key,read_only=True)
        stamp=datetime.fromtimestamp(now,timezone.utc).strftime('%Y%m%d_%H%M%S')
        out=(self.folder/('report_'+stamp+'_stdout.log')).open('ab',buffering=0)
        err=(self.folder/('report_'+stamp+'_stderr.log')).open('ab',buffering=0)
        command=[sys.executable,'-u','-B','-X','utf8','-E','-s','-m','signaldesk.final_report_worker',
                 '--folder',str(self.folder),'--budget-seconds','900']
        try:
            from .final_report_worker import health
            health(self.folder,key,'claimed',now)
            process=self.popen(command,cwd=self.workspace,stdin=subprocess.DEVNULL,stdout=out,stderr=err,
                               creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
        except OSError:
            out.close();err.close()
            # Persist an explicit failure, rather than retrying every two seconds.
            from .final_report_worker import health
            health(self.folder,key,'failed',now,code='REPORT_START_FAILED')
            return dict(state='failed',request_key=key,error_code='REPORT_START_FAILED',read_only=True)
        self.report_child=dict(process=process,started=now,request_key=key,stdout=out,stderr=err)
        return dict(state='starting',pid=process.pid,started_at=now,request_key=key,read_only=True)

    def _quote_status(self,state):
        try:
            path=self.folder/'status.json'
            if path.stat().st_size>64000:
                return None
            status=json.loads(path.read_text(encoding='utf-8'))
            stamp=datetime.fromisoformat(status['at_utc'].replace('Z','+00:00')).timestamp()
            return status if stamp>=state['started'] else None
        except (OSError,ValueError,TypeError,KeyError):
            return None

    def tick(self):
        now = self.clock()
        commands = child_commands(self.har,self.folder,now,segment_seconds=self.segment,
                                  learning_enabled=self.learning_enabled,
                                  validation_enabled=self.validation_enabled,notify_telegram=self.notify_telegram,
                                  root=self.root)
        statuses = {}
        for name,command in commands.items():
            if name in self.adoption_blocked:
                statuses[name]=dict(self.adoption_blocked[name])
                continue
            state = self.children.get(name)
            process=state.get('process') if state else None
            quote_status=None
            if name=='quotes' and state:
                quote_status=self._quote_status(state)
                if quote_status and quote_status.get('state')=='auth_required' and self.auth_fingerprint is None:
                    self.auth_fingerprint=state.get('har_fingerprint',self._har_fingerprint())
                elif (quote_status and quote_status.get('state') in ('authenticated','collecting')
                        and quote_status.get('demo_balance_verified') is True):
                    self.auth_fingerprint=None
            if process and process.poll() is None:
                statuses[name] = dict(state='auth_required' if name=='quotes' and self.auth_fingerprint is not None else 'running',
                    pid=process.pid,started_at=state['started'])
                if name=='quotes' and self.auth_fingerprint is not None:
                    statuses[name]['auth_har_fingerprint']=self.auth_fingerprint
                elif name=='quotes' and quote_status and quote_status.get('state') in ('finished','failed'):
                    statuses[name].update(state='finalizing',collector_state=quote_status['state'],
                                         instruction='Waiting for the previous collector process to exit; no duplicate is started')
                continue
            if state and not state.get('closed'):
                state['stdout'].close();state['stderr'].close();state['closed']=True
                state['retry_at'] = now if process and process.poll()==0 else now+min(300,5*2**min(state['failures'],6))
                if process and hasattr(process,'close'):
                    process.close()
            if name=='quotes' and self.auth_fingerprint is not None:
                current=self._har_fingerprint()
                if current is None or current==self.auth_fingerprint:
                    statuses[name]=dict(state='auth_required',auth_har_fingerprint=self.auth_fingerprint)
                    if process:
                        statuses[name].update(pid=process.pid,started_at=state['started'])
                    continue
                self.auth_fingerprint=None
                if state:
                    state['retry_at']=now
            flag = self._stop_path(name)
            if flag.exists():
                statuses[name] = dict(state='paused_by_stop_request')
                continue
            if name!='quotes' and not (self.folder/'analysis.sqlite3').exists():
                statuses[name] = dict(state='waiting_for_source')
                continue
            if state and now<state.get('retry_at',0):
                statuses[name] = dict(state='retry_wait',retry_at=state['retry_at'],failures=state['failures'],
                    started_at=state['started'])
                continue
            stamp = datetime.fromtimestamp(now,timezone.utc).strftime('%Y%m%d_%H%M%S')
            out = (self.folder/(name+'_'+stamp+'_stdout.log')).open('ab',buffering=0)
            err = (self.folder/(name+'_'+stamp+'_stderr.log')).open('ab',buffering=0)
            try:
                process = self.popen(command,cwd=self.workspace,stdin=subprocess.DEVNULL,stdout=out,stderr=err,
                    creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
            except OSError:
                out.close();err.close()
                failures=state.get('failures',0)+1 if state else 1
                retry=now+min(300,5*2**min(failures-1,6))
                self.children[name]=dict(process=None,started=now,stdout=out,stderr=err,closed=True,
                    failures=failures,retry_at=retry,har_fingerprint=self._har_fingerprint())
                statuses[name] = dict(state='start_failed',retry_at=retry,failures=failures,started_at=now)
                continue
            failures = (state['failures']+1 if state and now-state['started']<120 else 0)
            self.children[name] = dict(process=process,started=now,stdout=out,stderr=err,failures=failures,
                har_fingerprint=self._har_fingerprint())
            statuses[name] = dict(state='starting',pid=process.pid,started_at=now)
        try:
            reporting=self._tick_report(now)
        except (OSError,ValueError,TypeError):
            reporting=dict(state='unavailable',error_code='REPORT_STATUS_UNAVAILABLE',read_only=True)
        result = dict(at_utc=datetime.fromtimestamp(now,timezone.utc).isoformat(),
            mode='CONTINUOUS_ANALYSIS_ONLY',trading_enabled=False,source_folder=str(self.folder),
            started_at=self.started,supervisor_pid=os.getpid(),services=statuses,reporting=reporting,
            learning_enabled=self.learning_enabled,learning_mode='SHADOW_ONLY' if self.learning_enabled else 'DISABLED',
            validation_enabled=self.validation_enabled,notifications_enabled=self.notify_telegram,
            instruction='Continuous while this Windows session is running; stop via continuous.stop.request')
        atomic_json(self.root/'continuous_status.json',result)
        return result

    def _stop_path(self,name):
        if name=='quotes':return self.folder/'stop.request'
        if name=='learning':return self.folder/'learning'/'stop.request'
        if name=='archive':return self.folder/'archive_audit'/'stop.request'
        if name=='evaluation':return self.folder/'shadow'/'evaluation.stop.request'
        if name=='operations':return self.folder/'operations'/'stop.request'
        if name=='telegram_analytics':return self.folder/'telegram_analytics'/'stop.request'
        if name=='strategies':return self.folder/'strategy_lab'/'stop.request'
        if name=='control':return self.root/'telegram'/'control.stop.request'
        return self.root/name/'stop.request'

    def shutdown(self):
        if self.report_child is not None:
            from .final_report_worker import STOP
            (self.folder/STOP).write_text('stop\n',encoding='ascii')
        for name in self.children:
            target=self._stop_path(name)
            target.parent.mkdir(parents=True,exist_ok=True)
            target.write_text('stop\n',encoding='ascii')
        end = time.monotonic()+20
        for child in self.children.values():
            if child.get('process') is None:
                continue
            try:
                child['process'].wait(timeout=max(.1,end-time.monotonic()))
            except subprocess.TimeoutExpired:
                pass  # Do not force-kill a process saving its research report.
            if not child.get('closed'):
                child['stdout'].close();child['stderr'].close()
            if hasattr(child['process'],'close'):
                child['process'].close()
        if self.report_child is not None:
            child=self.report_child
            try:child['process'].wait(timeout=max(.1,end-time.monotonic()))
            except subprocess.TimeoutExpired:pass
            for name in ('stdout','stderr'):child[name].close()
            if hasattr(child['process'],'close'):child['process'].close()


def main(argv=None):
    parser = argparse.ArgumentParser(description='Непрерывная аналитика SignalDesk без торговых заявок.')
    parser.add_argument('--har',type=Path)
    parser.add_argument('--folder',type=Path)
    parser.add_argument('--stop',action='store_true')
    learning=parser.add_mutually_exclusive_group()
    learning.add_argument('--enable-learning',action='store_true',help='Enable separate SHADOW_ONLY supervised learning')
    learning.add_argument('--disable-learning',action='store_true',help='Disable the separate learner on this startup')
    validation=parser.add_mutually_exclusive_group()
    validation.add_argument('--enable-validation',action='store_true')
    validation.add_argument('--disable-validation',action='store_true')
    alerts=parser.add_mutually_exclusive_group()
    alerts.add_argument('--notify-telegram',action='store_true')
    alerts.add_argument('--quiet-alerts',action='store_true')
    parser.add_argument('--adopt-current',action='store_true',
                        help='Verify and adopt existing quote-only children without restarting them')
    args = parser.parse_args(argv)
    root = data_folder();root.mkdir(parents=True,exist_ok=True)
    if args.stop:
        (root/'continuous.stop.request').write_text('stop\n',encoding='ascii')
        return 0
    if args.har is None or not args.har.is_file():
        parser.error('Укажите существующий HAR демосчёта через --har.')
    if args.adopt_current and args.folder is None:
        parser.error('--adopt-current требует явную папку текущей сессии через --folder.')
    lock = InstanceLock(root/'continuous.lock')
    if not lock.acquire():
        print('Непрерывная аналитика уже запущена.')
        return 1
    supervisor = None
    try:
        folder = (args.folder or root/'analysis'/datetime.now().strftime('continuous_%Y%m%d_%H%M%S')).resolve()
        folder.mkdir(parents=True,exist_ok=True)
        if args.enable_learning or args.disable_learning:
            atomic_json(root/'learning_config.json',dict(schema_version=1,
                enabled=args.enable_learning,mode='SHADOW_ONLY'))
        enabled=learning_config(root)
        config=validation_config(root)
        if args.enable_validation or args.disable_validation or args.notify_telegram or args.quiet_alerts:
            if args.enable_validation or args.disable_validation:config['enabled']=args.enable_validation
            if args.notify_telegram or args.quiet_alerts:config['notify_telegram']=args.notify_telegram
            atomic_json(root/'validation_config.json',dict(schema_version=1,mode='ANALYSIS_ONLY',**config))
        if config['enabled']:
            atomic_json(root/'startup_config.json',dict(schema_version=1,mode='ANALYSIS_ONLY',enabled=True,
                folder=str(folder),har=str(args.har.resolve())))
        if config['enabled'] or (folder/'shadow').exists():
            (folder/'shadow').mkdir(parents=True,exist_ok=True)
            atomic_json(folder/'shadow'/'config.json',dict(schema_version=1,mode='PAPER_ONLY',enabled=config['enabled']))
        # Validate adoption before changing the published session or stop flags.
        supervisor = Supervisor(args.har,folder,root,adopt_current=args.adopt_current,learning_enabled=enabled,
            validation_enabled=config['enabled'],notify_telegram=config['notify_telegram'])
        targets=(root/'continuous.stop.request',) if args.adopt_current else (
            root/'continuous.stop.request',folder/'stop.request',root/'telegram'/'stop.request',root/'calendar'/'stop.request',
            folder/'final_report.stop.request')
        if not args.adopt_current and enabled:
            targets=targets+(folder/'learning'/'stop.request',)
        validation_stops=(folder/'archive_audit'/'stop.request',folder/'shadow'/'evaluation.stop.request',
                          folder/'operations'/'stop.request',folder/'telegram_analytics'/'stop.request',
                          folder/'strategy_lab'/'stop.request',root/'telegram'/'control.stop.request')
        if not args.adopt_current and config['enabled']:
            targets=targets+validation_stops
        if not config['enabled']:
            for target in validation_stops:
                if target.parent.is_dir():target.write_text('stop\n',encoding='ascii')
        if not enabled and (folder/'learning').is_dir():
            (folder/'learning'/'stop.request').write_text('stop\n',encoding='ascii')
        for target in targets:
            target.unlink(missing_ok=True)
        atomic_json(root/'active_analysis_session.json',dict(mode='CONTINUOUS_DEMO_ANALYTICS',
            folder=str(folder),created_at=datetime.now(timezone.utc).isoformat(),trading_enabled=False,
            max_trades=0,supervisor_pid=os.getpid(),continuous=True,
            learning_enabled=enabled,learning_mode='SHADOW_ONLY' if enabled else 'DISABLED',
            validation_enabled=config['enabled']))
        while not supervisor.stop.exists():
            supervisor.tick()
            time.sleep(2)
        return 0
    except KeyboardInterrupt:
        return 0
    finally:
        if supervisor is not None:
            supervisor.shutdown()
        lock.close()


if __name__=='__main__':
    raise SystemExit(main())
