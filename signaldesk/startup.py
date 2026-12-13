"""Per-user recovery launcher. Fixed analysis-only commands; no order switches."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from .atomic_status import atomic_json
from .instance import InstanceLock
from .telegram_notify import data_folder

CONFIG='startup_config.json'


def load_config(root):
    root=Path(root).resolve()
    path=root/CONFIG
    if path.stat().st_size>16384:raise ValueError('STARTUP_CONFIG_TOO_LARGE')
    value=json.loads(path.read_text(encoding='utf-8-sig'))
    if (not isinstance(value,dict) or type(value.get('schema_version')) is not int
            or value['schema_version']!=1 or value.get('mode')!='ANALYSIS_ONLY'
            or type(value.get('enabled')) is not bool):
        raise ValueError('STARTUP_CONFIG_INVALID')
    if not value['enabled']:return dict(enabled=False)
    folder=Path(value['folder']).resolve()
    har=Path(value['har']).resolve()
    if not folder.is_relative_to(root/'analysis') or not folder.is_dir():
        raise ValueError('STARTUP_SOURCE_INVALID')
    if not har.is_file() or har.suffix.lower()!='.har':raise ValueError('STARTUP_HAR_MISSING')
    return dict(enabled=True,folder=folder,har=har)


def command(config,python):
    return [str(python),'-u','-B','-X','utf8','-E','-s','-m','signaldesk.continuous_analysis',
            '--har',str(config['har']),'--folder',str(config['folder'])]


def recover(root=None,*,popen=None,python=None,workspace=None,show_gui=False):
    root=Path(root or data_folder()).resolve()
    root.mkdir(parents=True,exist_ok=True)
    app=Path(workspace or Path(__file__).resolve().parent.parent).resolve()
    popen=popen or subprocess.Popen
    python=Path(python or sys.executable)
    result=dict(at_utc=datetime.now(timezone.utc).isoformat(),state='starting',
                trading_enabled=False,orders=0,mode='ANALYSIS_ONLY',gui_requested=bool(show_gui))
    lock=InstanceLock(root/'startup.lock')
    if not lock.acquire():return dict(result,state='launcher_busy')
    try:
        config=load_config(root)
        if not config['enabled']:
            result['state']='disabled'
            return result
        probe=InstanceLock(root/'continuous.lock')
        try:
            free=probe.acquire()
        finally:probe.close()
        if not free:
            result['state']='already_running'
        else:
            stamp=str(time.time_ns())
            with (root/('recovery_'+stamp+'_stdout.log')).open('ab',buffering=0) as out, \
                    (root/('recovery_'+stamp+'_stderr.log')).open('ab',buffering=0) as err:
                child=popen(command(config,python),cwd=app,stdin=subprocess.DEVNULL,stdout=out,stderr=err,
                            creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
            result.update(state='launched',launcher_pid=child.pid)
        if show_gui:
            desktop=InstanceLock(root/'desktop.lock')
            try:free=desktop.acquire()
            finally:desktop.close()
            if free:
                gui_python=python.with_name('pythonw.exe') if os.name=='nt' else python
                child=popen([str(gui_python),'-B','-X','utf8','-E','-s',str(app/'run.py')],cwd=app,
                            stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                            creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
                result['gui_launcher_pid']=child.pid
        return result
    except (OSError,ValueError,KeyError,TypeError):
        result.update(state='unavailable',error_code='STARTUP_CONFIG_OR_LAUNCH_UNAVAILABLE')
        return result
    finally:
        try:atomic_json(root/'startup_status.json',result)
        finally:lock.close()


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--background',action='store_true')
    parser.add_argument('--show-gui',action='store_true')
    args=parser.parse_args(argv)
    result=recover(show_gui=args.show_gui)
    if not args.background:print(json.dumps(result,ensure_ascii=False))
    return 1 if result['state']=='unavailable' else 0


if __name__=='__main__':raise SystemExit(main())
