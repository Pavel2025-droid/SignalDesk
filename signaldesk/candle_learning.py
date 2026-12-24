"""Small, independent diagnostic fits on observed closed 2/5 minute SMA trials.

No one-minute labels, payout transfer, order path or selection API. The only
inputs are the evaluator's validated, pre-outcome frame receipts and exits.
The holdout scores are retrospective even when the SMA directions were sealed.
"""
from contextlib import closing
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
import time

from . import learning_data, learning_model as lm, shadow_frames as frames
from .atomic_status import atomic_json
from .instance import InstanceLock
from .atomic_files import atomic_write_text as _atomic_write

VERSION = 'paper_candle_training_v1'
LIMIT = 6000
INTERVAL = 900
MIN_ROWS = 500
MIN_TIMES = 30
POLL_INTERVAL = 30
BUDGET_SECONDS = 6
RETRY_INTERVAL = 180
REPORT_FORMAT = 2
MAX_REPORT_BYTES = 100_000
ERROR_CODES = frozenset(('CANDLE_BUDGET_EXCEEDED','CANDLE_STOP_REQUESTED','CANDLE_DATA_INVALID','CANDLE_SOURCE_UNAVAILABLE'))
WAIT_REASONS = frozenset(('MIN_ROWS','MIN_TIMES','MIN_TRAINING_ROWS','MIN_CONTROL_ROWS',
                          'MIN_TRAINING_TIMES','MIN_TRAINING_CLASS','CONTROL_CLASSES'))


def train(rows, period, horizon, check):
    if (period,horizon) not in frames.PAIRS:
        raise ValueError('Unknown candle protocol')
    minutes=sorted({int(r['created']//60) for r in rows})
    result=dict(state='waiting',period=period,horizon=horizon,n=len(rows),times=len(minutes),
                minimum_rows=MIN_ROWS,minimum_times=MIN_TIMES,sample_limit=LIMIT,
                minimum_training_rows=200,minimum_control_rows=100,
                minimum_training_times=15,minimum_training_class=20,
                class_counts={str(y):sum(r['y']==y for r in rows) for y in (0,1)},
                reason_codes=[],eligible_for_live=False)
    reasons=result['reason_codes']
    if len(rows)<MIN_ROWS:
        reasons.append('MIN_ROWS')
    if len(minutes)<MIN_TIMES:
        reasons.append('MIN_TIMES')
    if reasons:
        return result
    boundary=minutes[int(.7*len(minutes))]*60
    # Leave an entire settlement grace window before the first holdout minute.
    before=[r for r in rows if r['created']+horizon+7<boundary]
    later=[r for r in rows if r['created']>=boundary]
    training_classes={str(y):sum(r['y']==y for r in before) for y in (0,1)}
    training_times=len({int(r['created']//60) for r in before})
    result.update(training=len(before),control=len(later),purged=len(rows)-len(before)-len(later),
                  training_times=training_times,training_class_counts=training_classes,
                  control_class_counts={str(y):sum(r['y']==y for r in later) for y in (0,1)})
    if len(before)<200:
        reasons.append('MIN_TRAINING_ROWS')
    if len(later)<100:
        reasons.append('MIN_CONTROL_ROWS')
    if training_times<15:
        reasons.append('MIN_TRAINING_TIMES')
    if min(training_classes.values())<20:
        reasons.append('MIN_TRAINING_CLASS')
    if {r['y'] for r in later}!={0,1}:
        reasons.append('CONTROL_CLASSES')
    if reasons:
        return result
    means,scales,weights,bias,prior=lm._fit_coefficients(before,check,12)
    model=dict(means=means,scales=scales,weights=weights,intercept=bias,prior=prior)
    predictions=[lm._probability(weights,bias,lm._standardize(r['x'],means,scales)) for r in later]
    def score(pairs):
        return math.fsum((p-r['y'])**2 for p,r in pairs)/len(later)
    result.update(state='trained',run_id=lm._digest([VERSION,period,horizon,model,[r['digest'] for r in before]]),
                  fit=model,training=len(before),control=len(later),purged=len(rows)-len(before)-len(later),
                  last_train_due=max(r['created'] for r in before)+horizon,first_test=min(r['created'] for r in later),
                  brier=score(zip(predictions,later,strict=True)),constant_brier=score((prior,r) for r in later),
                  at65=sum(p>=.65 for p in predictions))
    return result


def examples(db,period,horizon,now,key,check):
    # Every window has a separate query and its own binary classification task.
    # A missing/tied tick is never a loss. Trim a partial oldest minute in full.
    # Avoid scanning every READY trial and sorting it before applying the limit.
    raw=db.execute("""SELECT t.created,t.asset,t.direction,t.receipt_hash,r.result,r.exit_ts,r.exit_price,r.received,
                      e.receipt_hash,e.payload_json,t.entry
                FROM frame_trials t INDEXED BY frame_time JOIN frame_results r USING(receipt_id,period,horizon)
                JOIN evaluation_records e ON e.receipt_id=t.receipt_id
               WHERE t.period=? AND t.horizon=? AND t.state='READY' AND r.result IN ('WIN','LOSS')
                 AND t.created BETWEEN ? AND ? ORDER BY t.created DESC,t.receipt_id DESC LIMIT ?""",
                   (period,horizon,now-604800,now-horizon-7,LIMIT+1)).fetchall()
    if len(raw)>LIMIT:
        oldest=int(raw[-1][0]//60)
        raw=[r for r in raw if int(r[0]//60)>oldest]
    rows=[]
    seen=set()
    for i,(created,asset,direction,digest,label,ts,exit_price,received,h,payload,entry) in enumerate(reversed(raw)):
        if not i%32:
            check()
        p=json.loads(payload)
        f=p['candles'][str(period)]
        due=created+horizon
        if not (digest==h==frames._digest(p) and p['asset']==asset and p['source_key']==key
                and p['created']==created and p['entry']==entry and p['created']<=p['recorded_at']<=created+5
                and p['prospective_not_before']<=created and p['prediction_id'] not in seen
                and f['version']==frames.VERSION and f['direction']==direction and direction in ('call','put')
                and f['last_received']<=created and f['last_ts']<int(created//period)*period
                and period in frames.aligned(created) and due<=ts<=received<=due+5
                and lm._finite(exit_price) and exit_price>0 and exit_price!=entry
                and ((direction=='call')==(exit_price>entry))==(label=='WIN')):
            raise ValueError('Candle training proof mismatch')
        x=learning_data._features(dict(direction=direction,evidence=dict(formation_closes_10=f['closes'])))
        if x is None:
            raise ValueError('Invalid candle features')
        seen.add(p['prediction_id'])
        rows.append(dict(asset=asset,created=created,x=x,y=int(label=='WIN'),digest=digest))
    return rows


def lines(data):
    text=['# Обучение на свечах 2 и 5 минут','',data['at_utc'],'',
          'По каждому сочетанию свечи и срока обучается отдельная модель. '
          'Изучаются только проверенные прогнозы текущего эксперимента без ничьих.',
          'Дата в заголовке — публикация отчёта. Время результата и состояние последней попытки указаны отдельно.',
          '', '| Свеча / срок | Исходы / минуты | Результат, UTC | Последняя попытка | Проверка / Brier |',
          '|---|---|---|---|---|']
    for period,horizon in frames.PAIRS:
        key=f'{period}_{horizon}';r=data['runs'].get(key);a=data['attempts'][key]
        state={'not_attempted':'Ещё не запускался','trained':'Обучено','waiting':'Сбор данных',
               'timeout':'Превышен бюджет','error':'Ошибка данных или хранилища','stopped':'Остановлено'}.get(a['state'],'Недоступно')
        reason=a.get('error_code') if isinstance(a.get('error_code'),str) and a['error_code'] in ERROR_CODES else None
        if reason:state+=' · '+reason
        if r:
            stamp=datetime.fromtimestamp(r['as_of'],timezone.utc).isoformat()
            sample=f"{r['n']} / {r['times']}"
            score=(f"{r['control']} / {r['brier']:.6f}; частота {r['constant_brier']:.6f}"
                   if r['state']=='trained' else ', '.join(code for code in r.get('reason_codes',[]) if isinstance(code,str) and code in WAIT_REASONS) or 'Ожидание данных')
            if data['as_of']-r['as_of']>1200:stamp+=' · устарел'
        else:stamp='—';sample='неизвестно';score='—'
        text.append(f'| {period//60} / {horizon//60} мин | {sample} | {stamp} | {state} | {score} |')
    return '\n'.join(text+['','Минимум 500 примеров и 30 разных минут. Проверяются размер обеих выборок и классы.',
          f'Окно выборки: не более {LIMIT} строк за 7 суток; неполная самая ранняя минута исключается.',
          'Одна попытка использует собственный бюджет 6 секунд. Ошибка не меняет время прежнего результата.',
          'Ошибки измерены на последующей части истории. При оценке 50% Brier равна 0,25. '
          'Меньше — лучше. Модели не управляют сигналами и сделками.',''])


def _finite(value):
    return type(value) in (int,float) and math.isfinite(value)


def _identity(folder):
    result={}
    for name,path in (('analysis',folder/'analysis.sqlite3'),('evaluation',folder/'shadow/evaluation.sqlite3')):
        if path.resolve()!=path or not path.is_file() or path.stat().st_nlink!=1:
            raise OSError('Candle source is unavailable or redirected')
        stat=path.stat();result[name]=dict(device=stat.st_dev,inode=stat.st_ino)
    return result


def _load_report(dest,key,identity,now):
    attempts={f'{p}_{h}':dict(state='not_attempted',attempted_at=None,completed_at=None,
                            elapsed_seconds=None,next_due=0.,error_code=None) for p,h in frames.PAIRS}
    report=dict(version=VERSION,format_version=REPORT_FORMAT,source_key=key,source_identity=identity,
                source_available=identity is not None,
                as_of=now,mode='SHADOW_ONLY',eligible_for_live=False,trading_enabled=False,
                runs={},attempts=attempts,cursor=0)
    path=dest/'candles.json'
    if not path.is_file():return report
    if path.stat().st_size>MAX_REPORT_BYTES:raise ValueError('Candle report is oversized')
    try:old=json.loads(path.read_text(encoding='utf-8-sig'))
    except (ValueError,TypeError):return report
    if (not isinstance(old,dict) or old.get('version')!=VERSION or old.get('mode')!='SHADOW_ONLY'
            or old.get('eligible_for_live') is not False or old.get('trading_enabled') is not False):return report
    if old.get('source_key')!=key or (identity is not None and old.get('source_identity') is not None
                                    and old['source_identity']!=identity):
        atomic_json(dest/'candles.previous-source.json',old)
        report['migration_reason']='CANDLE_SOURCE_IDENTITY_CHANGED'
        return report
    if identity is None:report['source_identity']=old.get('source_identity')
    legacy=old.get('format_version')!=REPORT_FORMAT
    for pair in attempts:
        row=old.get('runs',{}).get(pair) if isinstance(old.get('runs'),dict) else None
        if (isinstance(row,dict) and row.get('state') in ('waiting','trained')
                and f"{row.get('period')}_{row.get('horizon')}"==pair
                and type(row.get('n')) is int and 0<=row['n']<=LIMIT
                and type(row.get('times')) is int and 0<=row['times']<=row['n']
                and row.get('minimum_rows')==MIN_ROWS and row.get('minimum_times')==MIN_TIMES):
            stamp=old.get('as_of') if legacy else row.get('as_of')
            if _finite(stamp) and 0<=stamp<=now+5:
                report['runs'][pair]=dict(row,as_of=stamp)
                if 'reason_codes' in row:
                    codes=row['reason_codes']
                    report['runs'][pair]['reason_codes']=[code for code in codes if isinstance(code,str) and code in WAIT_REASONS] if isinstance(codes,list) else []
                if legacy:
                    attempts[pair].update(state=row['state'],attempted_at=stamp,completed_at=stamp,
                                          next_due=stamp+INTERVAL)
        item=old.get('attempts',{}).get(pair) if isinstance(old.get('attempts'),dict) else None
        if (not legacy and isinstance(item,dict) and item.get('state') in
                ('not_attempted','trained','waiting','timeout','error','stopped')
                and _finite(item.get('next_due')) and 0<=item['next_due']<=now+INTERVAL+5
                and (item.get('attempted_at') is None or _finite(item['attempted_at']) and item['attempted_at']<=now+5)):
            attempts[pair]={name:item.get(name) for name in attempts[pair]}
            code=attempts[pair]['error_code']
            if code is not None and (not isinstance(code,str) or code not in ERROR_CODES):
                attempts[pair]['error_code']='CANDLE_DATA_INVALID'
    if type(old.get('cursor')) is int and 0<=old['cursor']<len(frames.PAIRS):report['cursor']=old['cursor']
    return report


def refresh(folder,*,now=None,monotonic=None,wall_clock=None,budget_seconds=BUDGET_SECONDS):
    """Advance one due protocol. Failed attempts retain independently dated results."""
    if not _finite(budget_seconds) or not 0<budget_seconds<=BUDGET_SECONDS:
        raise ValueError('Candle budget must be positive and no greater than six seconds')
    folder=Path(folder).resolve();dest=folder/'learning';src=folder/'shadow/evaluation.sqlite3'
    if not dest.is_dir() or dest.resolve()!=dest:return dict(state='unavailable',selected=None)
    if (dest/'stop.request').exists():return dict(state='stopped',selected=None)
    for name in ('candles.json','candles.md','candles.lock','candles.previous-source.json'):
        path=dest/name
        if path.resolve()!=path or path.exists() and path.stat().st_nlink!=1:
            raise ValueError('Candle output is redirected')
    lock=InstanceLock(dest/'candles.lock')
    if not lock.acquire():return dict(state='busy',selected=None)
    try:
        clock=monotonic or time.monotonic
        origin=clock()
        wall=wall_clock or ((lambda:now+max(0.,clock()-origin)) if now is not None else time.time)
        stamp=wall() if now is None else now
        if not _finite(stamp) or stamp<0:raise ValueError('Valid candle time required')
        from .shadow_live import source_key
        key=source_key(folder/'analysis.sqlite3')
        try:identity=_identity(folder)
        except OSError:identity=None
        report=_load_report(dest,key,identity,stamp)
        selected=None
        for offset in range(len(frames.PAIRS)):
            index=(report['cursor']+offset)%len(frames.PAIRS)
            period,horizon=frames.PAIRS[index];pair=f'{period}_{horizon}'
            if report['attempts'][pair]['next_due']<=stamp:
                selected=(index,period,horizon,pair);break
        if selected is None:
            return dict(state='idle',selected=None,next_due=min(a['next_due'] for a in report['attempts'].values()))
        index,period,horizon,pair=selected
        started=clock();deadline=started+budget_seconds;failure=None
        def cancelled():
            nonlocal failure
            if (dest/'stop.request').exists():failure='CANDLE_STOP_REQUESTED'
            elif clock()>=deadline:failure='CANDLE_BUDGET_EXCEEDED'
            return failure is not None
        def check():
            if cancelled():raise TimeoutError('Candle work cancelled')
        state='error';error=None
        try:
            check()
            if identity is None:raise OSError('Candle source unavailable')
            with closing(sqlite3.connect(src.as_uri()+'?mode=ro',uri=True,timeout=.25)) as db:
                db.execute('pragma query_only=ON');db.execute('pragma trusted_schema=OFF')
                db.set_progress_handler(lambda:int(cancelled()),2500)
                db.execute('BEGIN')
                if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='frame_results'").fetchone():
                    raise OSError('Candle schema missing')
                rows=examples(db,period,horizon,stamp,key,check)
                result=train(rows,period,horizon,check)
            check()
            if _identity(folder)!=identity:raise ValueError('Candle source changed during work')
            if not isinstance(result,dict) or result.get('state') not in ('waiting','trained'):
                raise ValueError('Invalid candle result')
            report['runs'][pair]=dict(result,as_of=stamp)
            state=result['state']
        except (OSError,sqlite3.Error,ValueError,KeyError,TypeError,ArithmeticError,RuntimeError) as exc:
            if failure=='CANDLE_STOP_REQUESTED':state='stopped';error=failure
            elif failure=='CANDLE_BUDGET_EXCEEDED' or clock()>=deadline:
                state='timeout';error='CANDLE_BUDGET_EXCEEDED'
            else:
                state='error';error=('CANDLE_SOURCE_UNAVAILABLE' if isinstance(exc,(OSError,sqlite3.Error))
                                     else 'CANDLE_DATA_INVALID')
        elapsed=max(0.,clock()-started);completed=wall()
        if not _finite(completed) or completed<stamp:completed=stamp+elapsed
        report['attempts'][pair]=dict(state=state,attempted_at=stamp,completed_at=completed,
            elapsed_seconds=elapsed,next_due=completed+(INTERVAL if state in ('trained','waiting') else RETRY_INTERVAL),error_code=error)
        report['cursor']=(index+1)%len(frames.PAIRS)
        summary_state=('stopped' if state=='stopped' else 'ready' if len(report['runs'])==4 and
                       all(a['state'] in ('trained','waiting') for a in report['attempts'].values()) else 'partial')
        report.update(as_of=completed,at_utc=datetime.fromtimestamp(completed,timezone.utc).isoformat(),state=summary_state)
        atomic_json(dest/'candles.json',report)
        _atomic_write(dest/'candles.md',lines(report))
        return dict(state=state,selected=pair,next_due=min(a['next_due'] for a in report['attempts'].values()),
                    elapsed_seconds=elapsed,error_code=error)
    finally:lock.close()
