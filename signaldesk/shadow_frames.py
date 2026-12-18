"""Sealed SMA comparisons on 2 and 5 minute candles. No broker or Telegram API."""
from __future__ import annotations

import hashlib
import json
import math

VERSION = 'shadow_sma_closed_frames_v1'
PERIODS = (120,300)
PAIRS = ((120,60),(120,120),(300,60),(300,300))


def aligned(created):
    return tuple(s for s in PERIODS if created%s<=5)


def _digest(obj):
    return hashlib.sha256(json.dumps(obj,sort_keys=True,ensure_ascii=False,allow_nan=False,
                                     separators=(',',':')).encode()).hexdigest()


def _edges(db,asset,t,created):
    # Cover every constituent minute, including the ones between the closes.
    # Only observations known before formation are admissible.
    args=(asset,t,t+60,created)
    sql="""SELECT ts,price,received FROM quotes WHERE asset=? AND ts>=? AND ts<?
           AND kind='stream' AND ts<=received AND received<=? AND received<=ts+5
           AND typeof(price) IN ('integer','real') AND price>0 ORDER BY ts """
    first=db.execute(sql+'ASC LIMIT 1',args).fetchone()
    if not first or first[0]>t+10 or not math.isfinite(first[1]):
        return None
    last=db.execute(sql+'DESC LIMIT 1',args).fetchone()
    if not last or last[0]<t+50 or not math.isfinite(last[1]):
        return None
    return (first,last)


def capture(db,asset,created,check,*,recent=()):
    """Seal the actual 10 close values and a digest over the supporting edges."""
    result={}
    edges=list(recent)
    end=int(created//60)*60
    for seconds in aligned(created):
        missing=False
        step=seconds//60
        for offset in range(len(edges)+1,10*step+1):
            if offset%8==0:
                check()
            pair=_edges(db,asset,end-60*offset,created)
            if not pair:
                missing=True
                break
            edges.append(pair)
        if missing:
            result[str(seconds)]=dict(version=VERSION,reason='INCOMPLETE_HISTORY')
            continue
        prices=[last[1] for first,last in edges[::step]]
        slow=math.fsum(prices)/10
        gap=math.fsum(prices[:3])/3-slow
        direction=None if abs(gap)/slow<.000001 else 'call' if gap>0 else 'put'
        result[str(seconds)]=dict(version=VERSION,closes=prices,edges_sha256=_digest(edges),
                                  last_ts=edges[0][1][0],last_received=max(q[2] for bar in edges for q in bar),
                                  direction=direction)
    return result


def schema(db):
    db.executescript("""
      CREATE TABLE IF NOT EXISTS frame_trials(
        receipt_id INTEGER NOT NULL, period INTEGER NOT NULL, horizon INTEGER NOT NULL,
        created REAL NOT NULL, due REAL NOT NULL, asset TEXT NOT NULL, entry REAL NOT NULL,
        baseline TEXT NOT NULL, direction TEXT, state TEXT NOT NULL, receipt_hash TEXT NOT NULL,
        PRIMARY KEY(receipt_id,period,horizon));
      CREATE INDEX IF NOT EXISTS frame_time ON frame_trials(created);
      CREATE INDEX IF NOT EXISTS frame_due ON frame_trials(state,due);
      CREATE TABLE IF NOT EXISTS frame_results(
        receipt_id INTEGER NOT NULL, period INTEGER NOT NULL,horizon INTEGER NOT NULL,
        result TEXT NOT NULL, exit_ts REAL, exit_price REAL, received REAL,
        PRIMARY KEY(receipt_id,period,horizon));
      CREATE TABLE IF NOT EXISTS frame_queue(
        receipt_id INTEGER NOT NULL, period INTEGER NOT NULL, due REAL NOT NULL,
        PRIMARY KEY(receipt_id,period));
      CREATE INDEX IF NOT EXISTS frame_wait ON frame_queue(due);
    """)
    for table in ('frame_results','frame_trials'):
        for op in ('UPDATE','DELETE'):
            db.execute(f"""CREATE TRIGGER IF NOT EXISTS {table}_no_{op} BEFORE {op} ON {table}
                BEGIN SELECT RAISE(ABORT,'immutable frame evidence'); END""")


def _outcome(db,rid,period,horizon,direction,entry,tick,reason):
    state='REJECTED'
    if not reason:
        delta=tick[1]-entry
        state='TIE' if delta==0 else 'WIN' if (delta>0)==(direction=='call') else 'LOSS'
    db.execute('INSERT INTO frame_results VALUES (?,?,?,?,?,?,?)',
               (rid,period,horizon,state,*(tick if tick and not reason else (None,None,None))))


def observe(db,source,rid,p,digest,outcome,reason,check):
    # A bad short-term exit must not filter an otherwise valid longer trial.
    # Only already verified formation and capture, after the 60 s waiting period.
    if not p or not p.get('candles') or reason not in (None,'SETTLEMENT_MISSING','INVALID_FIRST_SETTLEMENT'):
        return
    actual=capture(source,p['asset'],p['created'],check)
    for period in aligned(p['created']):
        key=str(period)
        seal=p['candles'].get(key) if isinstance(p['candles'],dict) else None
        state='REJECTED'
        direction=None
        if isinstance(seal,dict) and seal.get('reason')=='INCOMPLETE_HISTORY':
            state='UNAVAILABLE'
        elif seal is not None and _digest(seal)==_digest(actual[key]):
            direction=seal.get('direction')
            state='READY' if direction else 'ABSTAIN'
        for horizon in (60,period):
            db.execute('INSERT INTO frame_trials VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                       (rid,period,horizon,p['created'],p['created']+horizon,p['asset'],p['entry'],
                        p['direction'],direction,state,digest))
        if state!='READY':
            continue
        tick=(outcome['exit_ts'],outcome['exit_price'],outcome['exit_received']) if outcome else None
        _outcome(db,rid,period,60,direction,p['entry'],tick,reason)
        db.execute('INSERT INTO frame_queue VALUES (?,?,?)',(rid,period,p['created']+period))


def settle(db,source,now,check,limit):
    rows=db.execute("""SELECT q.receipt_id,q.period,q.due,t.asset,t.entry,t.direction,t.receipt_hash,
                         e.receipt_hash,e.payload_json,t.created,t.baseline
        FROM frame_queue q JOIN frame_trials t
          ON q.receipt_id=t.receipt_id AND q.period=t.period AND t.horizon=q.period
        JOIN evaluation_records e ON e.receipt_id=q.receipt_id
        WHERE q.due<=? ORDER BY q.due,q.receipt_id LIMIT ?""",(now-7,limit)).fetchall()
    for rid,period,due,asset,entry,direction,digest,h,raw,created,baseline in rows:
        check()
        p=json.loads(raw)
        good=(h==digest==_digest(p) and period in PERIODS and created==p['created'] and due==created+period
              and p['asset']==asset and p['entry']==entry and p['direction']==baseline
              and p['candles'][str(period)]['direction']==direction)
        tick=source.execute("""SELECT ts,price,received FROM quotes WHERE asset=? AND kind='stream'
                        AND ts>=? AND ts<=? ORDER BY ts LIMIT 1""",(asset,due,due+5)).fetchone()
        valid=(good and tick and all(type(v) in (float,int) and math.isfinite(v) for v in tick)
               and tick[1]>0 and tick[0]<=tick[2]<=due+5)
        _outcome(db,rid,period,period,direction,entry,tick,not valid)
        db.execute('DELETE FROM frame_queue WHERE receipt_id=? AND period=?',(rid,period))


def summary(db,now):
    rows=db.execute("""SELECT t.period,t.horizon,COUNT(*),
             COUNT(CASE WHEN t.state='UNAVAILABLE' THEN 1 END),
             COUNT(CASE WHEN t.state='ABSTAIN' THEN 1 END),
             COUNT(CASE WHEN t.state='REJECTED' OR r.result='REJECTED' THEN 1 END),
             COUNT(CASE WHEN t.state='READY' AND r.result IS NULL THEN 1 END),
             COUNT(CASE WHEN r.result='TIE' THEN 1 END),
             COUNT(CASE WHEN r.result='WIN' THEN 1 END),
             COUNT(CASE WHEN r.result='LOSS' THEN 1 END),
             COUNT(CASE WHEN (r.result='WIN' AND t.direction=t.baseline)
                         OR (r.result='LOSS' AND t.direction!=t.baseline) THEN 1 END),
             COUNT(DISTINCT CASE WHEN r.result IN ('WIN','LOSS') THEN cast(t.created/60 as integer) END)
        FROM frame_trials t LEFT JOIN frame_results r USING(receipt_id,period,horizon)
        WHERE t.created BETWEEN ? AND ? GROUP BY t.period,t.horizon""",(now-86400,now)).fetchall()
    fields=('total','unavailable','abstain','rejected','pending','ties','wins','losses','baseline_wins','minutes')
    windows={f'{p}_{h}':dict.fromkeys((*fields,'n'),0) for p,h in PAIRS}
    for period,horizon,*values in rows:
        values=dict(zip(fields,values,strict=True))
        values['n']=values['wins']+values['losses']
        windows[f'{period}_{horizon}']=values
    return dict(version=VERSION,as_of=now,seconds=86400,windows=windows,eligible_for_live=False,
                trading_enabled=False,account_profit=False)


def lines(data):
    if not data:
        return []
    out=['','## Закрытые свечи · SMA 3/10 · последние 24 часа','',
         '| Свеча | Срок | Верно | Верно на 1 мин | Ничьи | Ожидание | Мало истории | Отказ SMA | Исключено |',
         '|---|---|---|---|---|---|---|---|---|']
    for p,h in PAIRS:
        r=data['windows'][f'{p}_{h}']
        out.append(f"| {p//60} мин | {h//60} мин | {r['wins']}/{r['n']} | {r['baseline_wins']}/{r['n']} | "
                   f"{r['ties']} | {r['pending']} | {r['unavailable']} | {r['abstain']} | {r['rejected']} |")
    return out+['','Сравнение с минутной свечой на тех же входах и сроках. '
                'Совпадающие моменты зависимы. Учитывается только направление движения цены.']
