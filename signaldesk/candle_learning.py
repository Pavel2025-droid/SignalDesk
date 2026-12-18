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
from .night_report import _atomic_write

VERSION = 'paper_candle_training_v1'
LIMIT = 2400
INTERVAL = 900
MIN_ROWS = 500
MIN_TIMES = 30


def train(rows, period, horizon, check):
    if (period,horizon) not in frames.PAIRS:
        raise ValueError('Unknown candle protocol')
    minutes=sorted({int(r['created']//60) for r in rows})
    result=dict(state='waiting',period=period,horizon=horizon,n=len(rows),times=len(minutes),
                minimum_rows=MIN_ROWS,minimum_times=MIN_TIMES,eligible_for_live=False)
    if len(rows)<MIN_ROWS or len(minutes)<MIN_TIMES:
        return result
    boundary=minutes[int(.7*len(minutes))]*60
    # Leave an entire settlement grace window before the first holdout minute.
    before=[r for r in rows if r['created']+horizon+7<boundary]
    later=[r for r in rows if r['created']>=boundary]
    if (len(before)<200 or len(later)<100 or min(sum(r['y']==y for r in before) for y in (0,1))<20
            or len({int(r['created']//60) for r in before})<15 or {r['y'] for r in later}!={0,1}):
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
    raw=db.execute("""SELECT t.created,t.asset,t.direction,t.receipt_hash,r.result,r.exit_ts,r.exit_price,r.received,
                      e.receipt_hash,e.payload_json,t.entry
                FROM frame_trials t JOIN frame_results r USING(receipt_id,period,horizon)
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
          '', '| Свеча | Срок | Исходы | Минут входа | Обучение | Проверка | Brier | Частота обучения, Brier |',
          '|---|---|---|---|---|---|---|---|']
    for r in data['runs'].values():
        end=(f"{r['training']} | {r['control']} | {r['brier']:.6f} | {r['constant_brier']:.6f}"
             if r['state']=='trained' else 'Сбор данных | — | — | —')
        text.append(f"| {r['period']//60} мин | {r['horizon']//60} мин | {r['n']} | {r['times']} | {end} |")
    return '\n'.join(text+['','Минимум 500 примеров и 30 разных минут. Проверяются размер обеих выборок и классы.',
          'Ошибки измерены на последующей части истории. При оценке 50% Brier равна 0,25. '
          'Меньше — лучше. Модели не управляют сигналами и сделками.',''])


def refresh(folder):
    """Bounded helper between main learning cycles. Keep the last good report on error."""
    folder=Path(folder).resolve()
    src=folder/'shadow/evaluation.sqlite3'
    dest=folder/'learning'
    if (not src.is_file() or src.resolve()!=src or src.stat().st_nlink!=1
            or not dest.is_dir() or dest.resolve()!=dest):
        return
    now=time.time()
    deadline=time.monotonic()+6
    def check():
        if time.monotonic()>deadline or (dest/'stop.request').exists():
            raise TimeoutError('Auxiliary training paused')
    from .shadow_live import source_key
    key=source_key(folder/'analysis.sqlite3')
    report=dict(version=VERSION,source_key=key,at_utc=datetime.fromtimestamp(now,timezone.utc).isoformat(),
                as_of=now,mode='SHADOW_ONLY',eligible_for_live=False,trading_enabled=False,runs={})
    with closing(sqlite3.connect(src.as_uri()+'?mode=ro',uri=True,timeout=.25)) as db:
        db.execute('pragma query_only=ON')
        db.execute('pragma trusted_schema=OFF')
        db.set_progress_handler(lambda:int(time.monotonic()>deadline),2500)
        db.execute('BEGIN')
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='frame_results'").fetchone():
            return
        for period,horizon in frames.PAIRS:
            check()
            rows=examples(db,period,horizon,now,key,check)
            report['runs'][f'{period}_{horizon}']=train(rows,period,horizon,check)
    check()
    atomic_json(dest/'candles.json',report)
    _atomic_write(dest/'candles.md',lines(report))
