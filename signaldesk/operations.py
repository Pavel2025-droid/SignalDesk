"""Bounded local operational snapshot and deduplicated optional owner alerts."""
from __future__ import annotations

import argparse
from datetime import datetime,timezone
import hashlib
import json
import math
from pathlib import Path
import time

from . import health
from .execution_status import snapshot as execution_snapshot
from .atomic_status import atomic_json
from .signal_receipts import source_key
from .instance import InstanceLock
from .telegram_notify import data_folder

MAX_JSON=2_000_000
STALE_SECONDS={'quotes':60,'telegram':90,'calendar':180,'learning':180,'archive':180,'evaluation':90,'capture':150}
STALE_SECONDS.update(telegram_analytics=120,strategies=120,control=90)


def _read(path):
    try:
        if path.stat().st_size>MAX_JSON:return dict(state='unavailable',error_code='STATUS_TOO_LARGE')
        with path.open('rb') as stream:raw=stream.read(MAX_JSON+1)
        if len(raw)>MAX_JSON:return dict(state='unavailable',error_code='STATUS_TOO_LARGE')
        value=json.loads(raw)
        return value if isinstance(value,dict) else dict(state='unavailable',error_code='STATUS_NOT_OBJECT')
    except (OSError,ValueError):return dict(state='unavailable',error_code='STATUS_NOT_AVAILABLE')


def _timestamp(value):
    try:
        result=datetime.fromisoformat(value.replace('Z','+00:00')).timestamp()
        return result if math.isfinite(result) else None
    except (ValueError,AttributeError,TypeError,OverflowError):return None


def snapshot(folder,root=None,now=None):
    folder=Path(folder).resolve();root=Path(root or data_folder()).resolve()
    now=time.time() if now is None else now
    if type(now) not in (int,float) or not math.isfinite(now):raise ValueError('Finite now required')
    paths={'quotes':folder/'status.json','telegram':root/'telegram/poll_status.json',
           'calendar':root/'calendar/status.json','learning':folder/'learning/status.json',
           'archive':folder/'archive_audit/status.json','evaluation':folder/'shadow/evaluation_status.json',
           'capture':folder/'shadow/capture_status.json',
           'telegram_analytics':folder/'telegram_analytics/status.json',
           'strategies':folder/'strategy_lab/status.json','control':root/'telegram/control_status.json'}
    services={};issues=[]
    for name,path in paths.items():
        value=_read(path)
        stamp=_timestamp(value.get('at_utc'))
        age=now-stamp if stamp is not None else None
        state=value.get('state','unavailable')
        stale=age is None or age< -5 or age>STALE_SECONDS[name]
        completed=name=='archive' and state in ('completed','complete')
        unhealthy=(not completed and stale) or state in ('auth_required','failed','unavailable','stopped')
        services[name]=dict(state=state,at_utc=value.get('at_utc'),age_seconds=age,
                            stale=stale,healthy=not unhealthy,details=value)
        if unhealthy:issues.append(dict(code=name.upper()+'_UNHEALTHY',service=name,
            reason='STATUS_STALE_OR_CLOCK_SKEW' if stale else state))
    supervisor=_read(root/'continuous_status.json')
    learning=services.get('learning',{}).get('details',{})
    paused=services.get('telegram_analytics',{}).get('details',{}).get('paused_scopes',0)
    if type(paused) is int and paused>0:
        issues.append(dict(code='DELIVERED_SIGNALS_AUTO_PAUSED',service='telegram_analytics',
                           reason='DELIVERED_AUTO_PAUSE_ACTIVE'))
    replays=learning.get('prospective_replay',[])
    for model in replays if isinstance(replays,list) else []:
        if (isinstance(model,dict) and type(model.get('selected_n')) is int and model['selected_n']>=100
                and type(model.get('selected_unit_ev')) in (int,float) and model['selected_unit_ev']<0):
            issues.append(dict(code='SHADOW_NEGATIVE_RESULT',service='learning',
                reason='NEGATIVE_POST_REGISTRATION_REPLAY_NOT_DELIVERED',model_id=str(model.get('model_id',''))[:128]))
    execution=execution_snapshot(root,now)
    if execution['requested_enabled'] and not execution['active']:
        issues.append(dict(code='DEMO_EXECUTION_NOT_ACTIVE',service='demo_execution',reason=execution['reason']))
    result=dict(at_utc=datetime.fromtimestamp(now,timezone.utc).isoformat(),state='attention' if issues else 'ok',
        mode='ANALYSIS_ONLY',trading_enabled=False,services=services,issues=issues,
        demo_execution=execution,
        supervisor=supervisor,evaluation=_read(folder/'shadow/metrics.json'),
        telegram_evaluation=_read(folder/'telegram_analytics/metrics.json'),
        strategy_comparison=_read(folder/'strategy_lab/metrics.json'),
        startup=_read(root/'startup_status.json'),task_registration=_read(root/'startup_task.json'))
    result['health']=health.build(result,_read(root/'telegram/selection_status.json'),
                                  source_key(folder/'analysis.sqlite3'),now)
    return result


def _publish_health(root,folder,doc):
    """Only the currently selected analysis may update the shared panel."""
    root=Path(root).resolve()
    active=_read(root/'active_analysis_session.json')
    chosen=active.get('folder')
    if not isinstance(chosen,str) or not chosen or active.get('trading_enabled') is not False:
        return False
    directory=root/'status'
    if (folder.resolve()!=Path(chosen).resolve() or not folder.resolve().is_relative_to(root/'analysis')
            or directory.resolve()!=directory or (directory/'health.json').is_symlink()):
        return False
    directory.mkdir(exist_ok=True)
    atomic_json(directory/'health.json',doc)
    return True


def _event_key(issue):
    return hashlib.sha256(json.dumps(issue,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def owner_alert(text):
    from .telegram_setup import default_folder,load_config,load_token
    from .telegram_notify import TelegramClient
    config=load_config(default_folder())
    return TelegramClient(load_token(),timeout=3).call('sendMessage',
        dict(chat_id=config['chat_id'],text=text,allow_paid_broadcast=False,
             link_preview_options=dict(is_disabled=True)))


def monitor_cycle(folder,root=None,*,now=None,notify=False,sender=None):
    root=Path(root or data_folder());folder=Path(folder)
    now=time.time() if now is None else now
    state_folder=folder/'operations';state_folder.mkdir(parents=True,exist_ok=True)
    previous=_read(state_folder/'monitor_state.json')
    started=previous.get('started_at',now)
    if type(started) not in (int,float) or started>now:started=now
    old_active=previous.get('active',{})
    if not isinstance(old_active,dict):old_active={}
    value=snapshot(folder,root,now)
    current={};events=previous.get('events',[])
    last_notice=previous.get('last_notice',{})
    if not isinstance(last_notice,dict):last_notice={}
    if not isinstance(events,list):events=[]
    for issue in value['issues']:
        key=_event_key(issue)
        old=old_active.get(key,{})
        if not isinstance(old,dict):old={}
        old_count=old.get('count',0)
        count=(old_count if type(old_count) is int and old_count>=0 else 0)+1
        item=dict(issue=issue,count=count,delivery=old.get('delivery','NEW'))
        if count>=2 and now-started>=120 and item['delivery']=='NEW':
            item['delivery']='LOCAL'
            event=dict(id=key,at_utc=value['at_utc'],issue=issue,delivery='LOCAL')
            events.append(event)
            if notify:
                prior=last_notice.get(issue['service'],float('-inf'))
                any_prior=last_notice.get('__any',float('-inf'))
                if type(prior) not in (int,float):prior=float('-inf')
                if type(any_prior) not in (int,float):any_prior=float('-inf')
                if now-prior<600 or now-any_prior<30:
                    item['delivery']='COOLDOWN';event['delivery']='COOLDOWN';current[key]=item
                    continue
                # Persist the intent first. Ambiguous results never auto-replay.
                item['delivery']='INTENT';event['delivery']='INTENT';current[key]=item
                last_notice[issue['service']]=now;last_notice['__any']=now
                atomic_json(state_folder/'monitor_state.json',dict(started_at=started,
                    active={**old_active,**current},events=events[-1000:],last_notice=last_notice))
                try:
                    result=(sender or owner_alert)('SignalDesk: '+issue['service']+' — '+issue['reason']+'. Проверьте панель состояния проекта.')
                    status='SENT' if isinstance(result,dict) and type(result.get('message_id')) is int else 'UNKNOWN'
                except Exception:status='UNKNOWN'  # Never include secret-bearing transport exceptions.
                item['delivery']=status;event['delivery']=status
        current[key]=item
    atomic_json(state_folder/'monitor_state.json',dict(started_at=started,active=current,
        events=events[-1000:],last_notice=last_notice))
    value['notification_enabled']=bool(notify)
    value['recent_events']=events[-20:]
    try:
        value['health_published']=_publish_health(root,folder,value['health'])
    except (OSError,ValueError,RuntimeError):
        value['health_published']=False
    try:
        from .signal_dashboard import write_dashboard
        write_dashboard(folder,value)
    except (OSError,ValueError,TypeError,OverflowError):
        value['dashboard_error']='DASHBOARD_WRITE_UNAVAILABLE'
    # Health/command readers need a small operational record, not another copy
    # of every model, hourly group and chart point already in separate metrics.
    published={k:v for k,v in value.items() if k not in ('evaluation','telegram_evaluation','strategy_comparison')}
    published['metric_files']=['shadow/metrics.json','telegram_analytics/metrics.json','strategy_lab/metrics.json']
    atomic_json(state_folder/'status.json',published)
    return value


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--folder',type=Path,required=True)
    p.add_argument('--deadline',type=float)
    p.add_argument('--notify-telegram',action='store_true')
    p.add_argument('--once',action='store_true')
    args=p.parse_args(argv)
    now=time.time();deadline=args.deadline if args.deadline is not None else now+43200
    if not math.isfinite(deadline) or not now<deadline<=now+43200:p.error('Bounded twelve-hour deadline required')
    base=args.folder.resolve()/'operations';base.mkdir(parents=True,exist_ok=True)
    lock=InstanceLock(base/'worker.lock')
    if not lock.acquire():return 3
    try:
        while time.time()<deadline and not (base/'stop.request').exists():
            monitor_cycle(args.folder,notify=args.notify_telegram)
            if args.once:return 0
            until=time.monotonic()+15
            while time.monotonic()<until and not (base/'stop.request').exists():time.sleep(.2)
        return 0
    finally:lock.close()


if __name__=='__main__':raise SystemExit(main())
