"""Bounded analytics of acknowledged Telegram forecasts, distinct from PAPER/orders."""
from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import time

from .atomic_status import atomic_json
from .instance import InstanceLock
from .atomic_files import atomic_write_text as _atomic_write
from .signal_receipts import MODEL, RULE_VERSION, decision_approved, source_key
from .data_paths import data_folder

VERSION='acknowledged_telegram_analytics_v1'
STOP='stop.request'
CYCLE_INTERVAL=10
MIN_SAMPLE=30
ROLLING_WINDOW=100
MAX_DRAWDOWN=10.0
MAX_JSON=2_000_000
MAX_METRIC_ROWS=100_000
PREDICTION_FIELDS=('asset','model','model_version','created','due','entry_ts','entry','direction')
RECEIPT_FIELDS=('source_key','prediction_id','asset','direction','model','model_version','created','due','entry_ts','payout','delivery_batch','telegram_message_id','sent_at','decision_json')


def _number(value):
    try:return type(value) in (int,float) and math.isfinite(value)
    except OverflowError:return False


def _packed(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)


def _hash(value):
    return hashlib.sha256(_packed(value).encode('utf-8')).hexdigest()


class _Cancelled(RuntimeError):
    pass


class _Budget:
    def __init__(self,path,seconds):
        self.path=path;self.deadline=time.monotonic()+seconds;self.reason=None

    def cancelled(self):
        if self.reason is None:
            if self.path.exists():self.reason='TELEGRAM_ANALYTICS_STOP_REQUESTED'
            elif time.monotonic()>=self.deadline:self.reason='TELEGRAM_ANALYTICS_BUDGET_EXCEEDED'
        return self.reason is not None

    def check(self):
        if self.cancelled():raise _Cancelled(self.reason)


def _readonly(path,budget):
    db=sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True,timeout=.25)
    try:
        db.execute('PRAGMA query_only=ON')
        db.set_progress_handler(lambda:int(budget.cancelled()),1000)
        db.execute('BEGIN')
        return db
    except Exception:
        db.close();raise


def _schema(db):
    db.executescript('''
    CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS attempts(
      ledger_rowid INTEGER PRIMARY KEY,batch TEXT UNIQUE NOT NULL,created REAL NOT NULL,
      status TEXT NOT NULL,message_id INTEGER,ids_json TEXT NOT NULL,identity_hash TEXT NOT NULL,
      request_at REAL,acknowledged_at REAL,http_seconds REAL);
    CREATE INDEX IF NOT EXISTS attempt_status ON attempts(status,ledger_rowid);
    CREATE TABLE IF NOT EXISTS attempt_categories(
      batch TEXT PRIMARY KEY,category TEXT NOT NULL,evidence TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS attempt_forecasts(
      batch TEXT NOT NULL,prediction_id INTEGER NOT NULL,asset TEXT NOT NULL,model_version TEXT NOT NULL,
      created REAL NOT NULL,due REAL NOT NULL,status TEXT NOT NULL,PRIMARY KEY(batch,prediction_id));
    CREATE INDEX IF NOT EXISTS attempt_forecast_scope ON attempt_forecasts(asset,model_version,created,status);
    CREATE TABLE IF NOT EXISTS records(
      id INTEGER PRIMARY KEY,source_key TEXT NOT NULL,prediction_id INTEGER NOT NULL,batch TEXT NOT NULL,
      telegram_message_id INTEGER NOT NULL,created REAL NOT NULL,due REAL NOT NULL,
      asset TEXT NOT NULL,model_version TEXT NOT NULL,identity_json TEXT NOT NULL,
      receipt_json TEXT,receipt_hash TEXT,status TEXT NOT NULL,reason TEXT NOT NULL,
      evaluated_at REAL NOT NULL,outcome_json TEXT,ack_latency REAL,
      UNIQUE(source_key,batch,prediction_id));
    CREATE INDEX IF NOT EXISTS record_time ON records(created,id);
    CREATE INDEX IF NOT EXISTS record_scope ON records(asset,model_version,created,id);
    CREATE INDEX IF NOT EXISTS record_pending ON records(status,due,id);
    CREATE TRIGGER IF NOT EXISTS record_identity_immutable BEFORE UPDATE OF source_key,prediction_id,batch,
      telegram_message_id,created,due,asset,model_version,identity_json ON records
      BEGIN SELECT RAISE(ABORT,'Telegram forecast identity is immutable'); END;
    CREATE TRIGGER IF NOT EXISTS receipt_snapshot_immutable BEFORE UPDATE OF receipt_json,receipt_hash ON records
      WHEN OLD.receipt_json IS NOT NULL AND (NEW.receipt_json IS NOT OLD.receipt_json OR NEW.receipt_hash IS NOT OLD.receipt_hash)
      BEGIN SELECT RAISE(ABORT,'Telegram receipt snapshot is immutable'); END;
    CREATE TABLE IF NOT EXISTS outcomes(
      record_id INTEGER PRIMARY KEY,asset TEXT NOT NULL,model_version TEXT NOT NULL,
      created REAL NOT NULL,due REAL NOT NULL,payout REAL NOT NULL,outcome TEXT NOT NULL,
      unit_return REAL NOT NULL,ack_latency REAL,entry REAL NOT NULL,exit_price REAL NOT NULL,
      exit_ts REAL NOT NULL,exit_received REAL NOT NULL);
    CREATE INDEX IF NOT EXISTS outcome_time ON outcomes(created,record_id);
    CREATE INDEX IF NOT EXISTS outcome_scope ON outcomes(asset,model_version,created,record_id);
    CREATE TRIGGER IF NOT EXISTS outcome_no_update BEFORE UPDATE ON outcomes
      BEGIN SELECT RAISE(ABORT,'Telegram outcome is immutable'); END;
    CREATE TRIGGER IF NOT EXISTS outcome_no_delete BEFORE DELETE ON outcomes
      BEGIN SELECT RAISE(ABORT,'Telegram outcome is immutable'); END;
    CREATE TABLE IF NOT EXISTS pauses(
      asset TEXT NOT NULL,model_version TEXT NOT NULL,active INTEGER NOT NULL,
      reason TEXT NOT NULL,started_at REAL NOT NULL,reset_cutoff REAL NOT NULL,
      PRIMARY KEY(asset,model_version));
    CREATE TABLE IF NOT EXISTS pause_resets(
      id INTEGER PRIMARY KEY,asset TEXT NOT NULL,model_version TEXT NOT NULL,reset_at REAL NOT NULL,
      action TEXT NOT NULL);
    ''')
    db.commit()


def _meta(db,key,default=None):
    row=db.execute('SELECT value FROM meta WHERE key=?',(key,)).fetchone()
    return json.loads(row[0]) if row else default


def _put(db,key,value):
    db.execute('INSERT OR REPLACE INTO meta VALUES (?,?)',(key,_packed(value)))


def _identity(path):
    stat=path.stat()
    return dict(path=str(path.resolve()),device=stat.st_dev,inode=stat.st_ino)


def _check_owned_database(output,source_path,ledger_path=None):
    """Never initialize our schema through a link into a read-only source."""
    path=output/'audit.sqlite3'
    if output.is_symlink() or path.is_symlink():raise ValueError('ANALYTICS_OUTPUT_LINK')
    if path.exists():
        for protected in (source_path,ledger_path):
            if protected is not None and protected.exists() and path.samefile(protected):
                raise ValueError('ANALYTICS_OUTPUT_SOURCE_ALIAS')


def _prediction(source,prediction_id):
    row=source.execute('SELECT '+','.join(PREDICTION_FIELDS)+' FROM predictions WHERE id=?',(prediction_id,)).fetchone()
    return dict(zip(PREDICTION_FIELDS,row)) if row else None


def _bind(db,source,ledger_path,source_path):
    identity=dict(source=_identity(source_path),ledger=_identity(ledger_path),source_key=source_key(source_path))
    previous=_meta(db,'identity')
    if previous is not None and previous!=identity:raise ValueError('ANALYTICS_SOURCE_IDENTITY_CHANGED')
    first=source.execute('SELECT id,'+','.join(PREDICTION_FIELDS)+' FROM predictions ORDER BY id LIMIT 1').fetchone()
    anchor=_hash(list(first)) if first else None
    old_anchor=_meta(db,'source_anchor')
    if old_anchor is not None and old_anchor!=anchor:raise ValueError('ANALYTICS_SOURCE_ANCHOR_CHANGED')
    with db:
        _put(db,'identity',identity)
        if anchor is not None:_put(db,'source_anchor',anchor)
    return identity['source_key']


def _ids(value):
    if not isinstance(value,str) or len(value)>40_000:raise ValueError('INVALID_DELIVERY_IDS')
    ids=json.loads(value)
    if not isinstance(ids,list) or len(ids)>1000 or any(type(n) is not int or not 0<n<=2**63-1 for n in ids):raise ValueError('INVALID_DELIVERY_IDS')
    return list(dict.fromkeys(ids))


def _receipt(ledger,key,prediction_id):
    if not ledger.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='forecast_receipts'").fetchone():return None
    row=ledger.execute('SELECT '+','.join(RECEIPT_FIELDS)+' FROM forecast_receipts WHERE source_key=? AND prediction_id=?',(key,prediction_id)).fetchone()
    return dict(zip(RECEIPT_FIELDS,row)) if row else None


def _timing(ledger,batch):
    if not ledger.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='delivery_timings'").fetchone():return (None,None,None)
    row=ledger.execute("SELECT request_at,acknowledged_at,http_seconds FROM delivery_timings WHERE batch=? AND status='SENT'",(batch,)).fetchone()
    return tuple(row) if row else (None,None,None)


def _ack_latency(formed,receipt,timing):
    candidates=[v for v in (timing[1],receipt.get('sent_at') if receipt else None) if _number(v)]
    ack=max(candidates) if candidates else None
    return ack-formed if _number(ack) and _number(formed) and ack>=formed else None


def _category(ledger,batch,created,ids):
    """Classify message intent by durable bindings, never infer a forecast from text."""
    if ids:return 'forecast','LINKED_PREDICTION_IDS_NOT_VERIFIED_OUTCOMES'
    exists=ledger.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='urgent_forecast_minutes'").fetchone()
    if exists:
        row=ledger.execute('SELECT minute,bar_minute,claimed FROM urgent_forecast_minutes WHERE minute=? AND batch=?',
                           (int(created//60),batch)).fetchone()
        if (row and type(row[0]) is int and type(row[1]) is int
                and row[0]==int(created//60) and 0<=row[1]<=row[0]*60 and row[1]%60==0
                and _number(row[2]) and created<=row[2]<=created+10):
            return 'emergency_observation','DURABLE_URGENT_RESERVATION_WITHOUT_PREDICTION_IDS'
    return 'unknown','NO_DIRECTIONAL_OR_URGENT_BINDING'


def _categorize(db,ledger,batch,created,ids):
    category,evidence=_category(ledger,batch,created,ids)
    db.execute('INSERT OR REPLACE INTO attempt_categories VALUES (?,?,?)',(batch,category,evidence))


def _message_inventory(db,ledger,now,batch_size,budget):
    # Older audit databases retain their outcomes unchanged. Category migration
    # progresses in bounded batches and reports the still-unclassified denominator.
    with db:
        rows=db.execute('''SELECT a.batch,a.created,a.ids_json FROM attempts a
            LEFT JOIN attempt_categories c ON c.batch=a.batch WHERE c.batch IS NULL
            ORDER BY a.ledger_rowid LIMIT ?''',(batch_size,)).fetchall()
        for batch,created,ids in rows:
            budget.check();_categorize(db,ledger,batch,created,_ids(ids))
        service=None
        if ledger.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='notice_dispatch'").fetchone():
            n=ledger.execute('''SELECT COUNT(*) FROM notice_dispatch
                WHERE status='SENT' AND message_id>0 AND sent_at>=? AND sent_at<=?''',
                (now-86400,now)).fetchone()[0]
            service=dict(acknowledged=n,scope='notice_dispatch_all_sources_not_attributed_to_this_analysis')
        _put(db,'service_dispatch_24h',dict(as_of=now,value=service))


def _copy_attempt(db,ledger,source,row,key,now,budget):
    rid,batch,created,status,message_id,packed_ids=row
    if not isinstance(batch,str) or not 0<len(batch)<=200 or not _number(created) or created<0:raise ValueError('INVALID_DELIVERY_IDENTITY')
    ids=_ids(packed_ids)
    signature=_hash(dict(batch=batch,created=created,ids=ids))
    previous=db.execute('SELECT status,identity_hash FROM attempts WHERE ledger_rowid=?',(rid,)).fetchone()
    if previous and previous[0]!='SENDING' and previous[1]!=signature:raise ValueError('TERMINAL_DELIVERY_IDENTITY_CHANGED')
    timing=_timing(ledger,batch)
    with db:
        db.execute('''INSERT INTO attempts VALUES (?,?,?,?,?,?,?,?,?,?)
          ON CONFLICT(ledger_rowid) DO UPDATE SET status=excluded.status,message_id=excluded.message_id,
          ids_json=excluded.ids_json,identity_hash=excluded.identity_hash,request_at=excluded.request_at,
          acknowledged_at=excluded.acknowledged_at,http_seconds=excluded.http_seconds''',
          (rid,batch,created,status,message_id,_packed(ids),signature,*timing))
        _categorize(db,ledger,batch,created,ids)
        if previous and previous[0]=='SENDING':db.execute('DELETE FROM attempt_forecasts WHERE batch=?',(batch,))
        for pid in ids:
            budget.check()
            prediction=_prediction(source,pid)
            asset=prediction['asset'] if prediction and isinstance(prediction['asset'],str) else '*'
            version=prediction['model_version'] if prediction and isinstance(prediction['model_version'],str) else '*'
            formed=prediction['created'] if prediction and _number(prediction['created']) else created
            due=prediction['due'] if prediction and _number(prediction['due']) else formed+60
            db.execute('INSERT OR REPLACE INTO attempt_forecasts VALUES (?,?,?,?,?,?,?)',(batch,pid,asset,version,formed,due,status))
            if status!='SENT':continue
            if type(message_id) is not int or message_id<=0:raise ValueError('SENT_WITHOUT_ACKNOWLEDGMENT')
            identity=dict(source_key=key,prediction_id=pid,batch=batch,message_id=message_id,attempt_created=created,source_prediction=prediction)
            encoded=_packed(identity)
            existing=db.execute('SELECT identity_json FROM records WHERE source_key=? AND batch=? AND prediction_id=?',(key,batch,pid)).fetchone()
            if existing and existing[0]!=encoded:raise ValueError('DELIVERED_FORECAST_IDENTITY_CHANGED')
            receipt=_receipt(ledger,key,pid)
            payload=_packed(receipt) if receipt and receipt['delivery_batch']==batch and receipt['telegram_message_id']==message_id else None
            db.execute('''INSERT OR IGNORE INTO records(source_key,prediction_id,batch,telegram_message_id,created,due,
              asset,model_version,identity_json,receipt_json,receipt_hash,status,reason,evaluated_at,ack_latency) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
              (key,pid,batch,message_id,formed,due,asset,version,encoded,payload,_hash(receipt) if payload else None,'PENDING','WAITING_FOR_SETTLEMENT_WINDOW',now,_ack_latency(formed,receipt if payload else None,timing)))
        _put(db,'cursor',max(rid,_meta(db,'cursor',0)))


def _validate(ledger,source,record,key,now):
    identity=json.loads(record['identity_json']);prediction=identity.get('source_prediction')
    receipt=_receipt(ledger,key,record['prediction_id'])
    if not prediction:return receipt,'SOURCE_FORECAST_MISSING'
    delivery=ledger.execute('SELECT source,ids,status,message_id,created FROM deliveries WHERE batch=?',
                            (record['batch'],)).fetchone()
    if (delivery is None or delivery[0]!=key or delivery[2]!='SENT' or
            delivery[3]!=record['telegram_message_id'] or
            delivery[4]!=identity['attempt_created'] or record['prediction_id'] not in _ids(delivery[1])):
        return receipt,'DELIVERY_PROOF_CHANGED'
    current=_prediction(source,record['prediction_id'])
    if current!=prediction:return receipt,'SOURCE_FORECAST_MUTATED'
    if receipt is None:
        timing=_timing(ledger,record['batch'])
        if _number(timing[1]) and timing[1]-record['created']>5:return None,'LATE_ACKNOWLEDGMENT'
        return None,'RECEIPT_METADATA_MISSING'
    if receipt['delivery_batch']!=record['batch'] or receipt['telegram_message_id']!=record['telegram_message_id']:return receipt,'RECEIPT_DELIVERY_BINDING_MISMATCH'
    if receipt['source_key']!=key:return receipt,'SOURCE_KEY_MISMATCH'
    if receipt['model']!=MODEL or receipt['model_version']!=RULE_VERSION:return receipt,'UNSUPPORTED_RECEIPT_MODEL_VERSION'
    expected=dict(asset=receipt['asset'],model=receipt['model'],model_version=receipt['model_version'],created=receipt['created'],due=receipt['due'],entry_ts=receipt['entry_ts'],entry=prediction['entry'],direction=receipt['direction'])
    if expected!=prediction:return receipt,'RECEIPT_FORECAST_BINDING_MISMATCH'
    if any(not _number(receipt[n]) for n in ('created','due','entry_ts','payout','sent_at')) or not _number(prediction['entry']):return receipt,'INVALID_RECEIPT_NUMERIC'
    timing=_timing(ledger,record['batch'])
    if any(v is not None for v in timing):
        if not all(_number(v) for v in timing) or not record['created']<=timing[0]<=timing[1]<=now or timing[2]<0:return receipt,'INVALID_DELIVERY_TIMING'
    effective_ack=max(receipt['sent_at'],timing[1]) if _number(timing[1]) else receipt['sent_at']
    if receipt['sent_at']<identity['attempt_created'] or not 0<=receipt['created']<=effective_ack<=now or effective_ack>=receipt['due'] or effective_ack-receipt['created']>5:return receipt,'LATE_ACKNOWLEDGMENT'
    if abs(receipt['due']-receipt['created']-60)>1e-6 or not 0<receipt['payout']<=100 or prediction['entry']<=0 or receipt['direction'] not in ('call','put') or not 0<=receipt['created']-receipt['entry_ts']<=5:return receipt,'INVALID_RECEIPT_HORIZON_OR_PRICE'
    try:decision=json.loads(receipt['decision_json'])
    except (ValueError,TypeError):return receipt,'INVALID_DECISION_PROOF'
    if not all(decision_approved(decision,created=receipt['created'],asset=receipt['asset'],direction=receipt['direction'],payout=receipt['payout'],at=at)
               for at in (receipt['sent_at'],effective_ack)):return receipt,'DECISION_PROOF_INVALID'
    entry=source.execute('SELECT price,kind,received FROM quotes WHERE asset=? AND ts=?',(receipt['asset'],receipt['entry_ts'])).fetchone()
    if not entry or entry[1]!='stream' or not all(_number(v) for v in (entry[0],entry[2])) or not math.isclose(entry[0],prediction['entry'],rel_tol=1e-10,abs_tol=1e-12) or not receipt['entry_ts']<=entry[2]<=receipt['created']:return receipt,'ENTRY_NOT_KNOWN_AT_FORMATION'
    return receipt,None


def _resolve(db,ledger,source,record_id,key,now,budget):
    budget.check();db.row_factory=sqlite3.Row
    record=dict(db.execute('SELECT * FROM records WHERE id=?',(record_id,)).fetchone());db.row_factory=None
    if record['status']!='PENDING' or now<record['due']+7:return
    duplicate=db.execute('SELECT 1 FROM records WHERE source_key=? AND prediction_id=? AND id<?',(key,record['prediction_id'],record_id)).fetchone()
    receipt,reason=_validate(ledger,source,record,key,now)
    payload=_packed(receipt) if receipt is not None and receipt['delivery_batch']==record['batch'] and receipt['telegram_message_id']==record['telegram_message_id'] else None
    if record['receipt_json'] is not None and record['receipt_json']!=payload:raise ValueError('RECEIPT_SNAPSHOT_MUTATED')
    outcome=None
    if duplicate:reason='DUPLICATE_DELIVERED_FORECAST'
    if reason is None:
        tick=source.execute('''SELECT ts,price,received FROM quotes WHERE asset=? AND kind='stream'
            AND ts>=? AND ts<=? ORDER BY ts LIMIT 1''',(record['asset'],record['due'],record['due']+5)).fetchone()
        if tick is None:reason='SETTLEMENT_MISSING'
        elif not all(_number(v) for v in tick) or tick[1]<=0 or not tick[0]<=tick[2]<=min(now,record['due']+5):reason='INVALID_FIRST_SETTLEMENT'
        else:
            prediction=json.loads(record['identity_json'])['source_prediction'];delta=tick[1]-prediction['entry']
            result='TIE' if delta==0 else 'WIN' if (delta>0)==(receipt['direction']=='call') else 'LOSS'
            unit_return=0.0 if result=='TIE' else receipt['payout']/100 if result=='WIN' else -1.0
            outcome=dict(outcome=result,unit_return=unit_return,entry=prediction['entry'],exit_ts=tick[0],exit_price=tick[1],exit_received=tick[2],payout=receipt['payout'],ack_latency=_ack_latency(record['created'],receipt,_timing(ledger,record['batch'])))
    with db:
        db.execute('UPDATE records SET receipt_json=?,receipt_hash=?,status=?,reason=?,evaluated_at=?,outcome_json=?,ack_latency=? WHERE id=?',
                   (payload,_hash(receipt) if payload else None,'RESOLVED' if outcome is not None else 'REJECTED',reason or 'VERIFIED_ACKNOWLEDGED_FORECAST',now,_packed(outcome) if outcome else None,_ack_latency(record['created'],receipt if payload else None,_timing(ledger,record['batch'])),record_id))
        if outcome is not None:
            db.execute('INSERT INTO outcomes VALUES ('+','.join('?' for _ in range(13))+')',
                       (record_id,record['asset'],record['model_version'],record['created'],record['due'],receipt['payout'],outcome['outcome'],outcome['unit_return'],outcome['ack_latency'],outcome['entry'],outcome['exit_price'],outcome['exit_ts'],outcome['exit_received']))


def _percentile(values,q):
    if not values:return None
    values=sorted(values);position=(len(values)-1)*q;lo=int(position);hi=min(lo+1,len(values)-1)
    return values[lo]+(values[hi]-values[lo])*(position-lo)


def _curve(values):
    by_due=defaultdict(float)
    for due,value in values:by_due[due]+=value
    equity=peak=drawdown=0.0;curve=[]
    for due,value in sorted(by_due.items()):
        equity+=value;peak=max(peak,equity);drawdown=max(drawdown,peak-equity)
        curve.append(dict(due=due,cumulative_units=equity,drawdown_units=peak-equity))
    if len(curve)>300:
        indexes={int(i*(len(curve)-1)/299) for i in range(300)}
        curve=[row for i,row in enumerate(curve) if i in indexes]
    return curve,drawdown


def _summarize(db,where='1',args=()):
    ids='SELECT id FROM records WHERE '+where
    counts=dict(db.execute('SELECT status,COUNT(*) FROM records WHERE '+where+' GROUP BY status',args).fetchall())
    if sum(counts.values())>MAX_METRIC_ROWS:raise ValueError('TELEGRAM_ANALYTICS_METRIC_ROW_LIMIT')
    values=db.execute('SELECT due,unit_return,outcome,ack_latency FROM outcomes WHERE record_id IN ('+ids+') ORDER BY due,record_id',args).fetchall()
    wins=sum(r[2]=='WIN' for r in values);losses=sum(r[2]=='LOSS' for r in values);ties=sum(r[2]=='TIE' for r in values)
    gross_win=sum(max(0,r[1]) for r in values);gross_loss=sum(max(0,-r[1]) for r in values)
    curve,drawdown=_curve([(r[0],r[1]) for r in values])
    # Latency includes every SENT occurrence with a known ACK, including late or
    # rejected forecasts, rather than only the easy-to-resolve outcomes.
    delays=[r[0] for r in db.execute('SELECT ack_latency FROM records WHERE '+where+' AND ack_latency IS NOT NULL',args) if _number(r[0])]
    return dict(n=len(values),total=sum(counts.values()),wins=wins,losses=losses,ties=ties,pending=counts.get('PENDING',0),rejected=counts.get('REJECTED',0),
                unit_ev=sum(r[1] for r in values)/len(values) if values else None,profit_factor=gross_win/gross_loss if gross_loss else None,
                max_drawdown=drawdown if values else None,sum_unit_returns=sum(r[1] for r in values) if values else None,
                win_rate=wins/(wins+losses) if wins+losses else None,equity_curve=curve,
                latency=dict(n=len(delays),unknown=sum(counts.values())-len(delays),p50=_percentile(delays,.5),p95=_percentile(delays,.95),max=max(delays) if delays else None,
                             scope='created_to_telegram_ack_upper_bound_not_phone_arrival'),account_profit=False)


def _guards(db,now,budget):
    scopes=db.execute('SELECT asset,model_version FROM records UNION SELECT asset,model_version FROM attempt_forecasts UNION SELECT asset,model_version FROM pauses LIMIT 1001').fetchall()
    if len(scopes)>1000:raise ValueError('GUARD_SCOPE_LIMIT_EXCEEDED')
    result=[]
    for asset,version in scopes:
        budget.check();row=db.execute('SELECT active,reason,started_at,reset_cutoff FROM pauses WHERE asset=? AND model_version=?',(asset,version)).fetchone()
        active,reason,started,cutoff=row if row else (0,'BOOTSTRAP_NO_MATURE_DELIVERIES',0,0)
        recent=db.execute('''SELECT id,status,reason FROM records WHERE asset=? AND model_version=? AND created>=?
          AND due+7<=? ORDER BY created DESC,id DESC LIMIT ?''',(asset,version,cutoff,now,ROLLING_WINDOW)).fetchall()
        unconfirmed=db.execute("SELECT COUNT(*) FROM attempt_forecasts WHERE asset=? AND model_version=? AND created>=? AND due+7<=? AND status IN ('UNKNOWN','SENDING')",(asset,version,cutoff,now)).fetchone()[0]
        bad=any(r[1]=='REJECTED' and r[2]!='DUPLICATE_DELIVERED_FORECAST' for r in recent);values=[]
        if recent:
            values=db.execute('SELECT due,unit_return FROM outcomes WHERE record_id IN ('+','.join('?' for _ in recent)+') ORDER BY due,record_id',[r[0] for r in recent]).fetchall()
        total=sum(v[1] for v in values);_,drawdown=_curve(values)
        if not active:
            if bad or unconfirmed:active=1;reason='DELIVERED_DATA_QUALITY_UNRESOLVED';started=now
            elif len(values)>=MIN_SAMPLE and (total/len(values)<=0 or drawdown>=MAX_DRAWDOWN):
                active=1;reason='DELIVERED_ROLLING_NEGATIVE_EV' if total/len(values)<=0 else 'DELIVERED_ROLLING_DRAWDOWN';started=now
            elif len(values)<MIN_SAMPLE:reason='BOOTSTRAP_UNDER_MIN_SAMPLE'
            else:reason='DELIVERED_ROLLING_ACCEPTABLE'
        db.execute('INSERT OR REPLACE INTO pauses VALUES (?,?,?,?,?,?)',(asset,version,int(active),reason,started,cutoff))
        result.append(dict(asset=asset,model_version=version,paused=bool(active),reason=reason,since=started,reset_cutoff=cutoff,
                           n=len(values),unit_ev=total/len(values) if values else None,max_drawdown=drawdown if values else None,unconfirmed_mature_attempts=unconfirmed))
    db.commit();return result


def build_metrics(db,key,now,budget):
    windows={}
    for name,seconds in [('24h',86400),('7d',604800)]:
        budget.check();windows[name]=_summarize(db,'created>=? AND created<=?',(now-seconds,now))
    for name,count in [('20',20),('100',100)]:
        budget.check();windows[name]=_summarize(db,'id IN (SELECT id FROM records WHERE created<=? ORDER BY created DESC,id DESC LIMIT ?)',(now,count))
    groups=db.execute('''SELECT asset,model_version,CAST(created/3600 AS INTEGER)%24,COUNT(*) FROM outcomes
       WHERE created>=? AND created<=? GROUP BY 1,2,3 ORDER BY COUNT(*) DESC,1,2,3 LIMIT 1001''',(now-604800,now)).fetchall()
    pair_hours=[]
    for asset,version,hour,n in groups[:1000]:
        budget.check();part=_summarize(db,'asset=? AND model_version=? AND CAST(created/3600 AS INTEGER)%24=? AND created>=? AND created<=?',(asset,version,hour,now-604800,now))
        part.pop('equity_curve',None);pair_hours.append(dict(asset=asset,model_version=version,utc_hour=hour,**part))
    counts=dict(db.execute('SELECT status,COUNT(*) FROM records GROUP BY status').fetchall())
    reasons=dict(db.execute("SELECT reason,COUNT(*) FROM records WHERE status!='RESOLVED' GROUP BY reason").fetchall())
    attempts=dict(db.execute('SELECT status,COUNT(*) FROM attempts GROUP BY status').fetchall())
    # One accepted message may carry zero, one or several forecast IDs.
    # Only the records table supplies directional forecast statistics.
    notices=db.execute("SELECT COUNT(*) FROM attempts WHERE status='SENT' AND ids_json='[]' "
                       "AND created>=? AND created<=?",(now-86400,now)).fetchone()[0]
    categories=dict(db.execute('''SELECT COALESCE(c.category,'unknown'),COUNT(*) FROM attempts a
        LEFT JOIN attempt_categories c ON c.batch=a.batch
        WHERE a.status='SENT' AND a.created>=? AND a.created<=? GROUP BY 1''',(now-86400,now)))
    inventory={name:categories.get(name,0) for name in ('forecast','emergency_observation','unknown')}
    inventory.update(acknowledged=sum(categories.values()),scope='this_source_acknowledged_messages',
                     counts_are_messages_not_forecasts=True)
    service=_meta(db,'service_dispatch_24h',{})
    service=service.get('value') if service.get('as_of')==now else None
    unique=db.execute('SELECT COUNT(*) FROM (SELECT DISTINCT source_key,prediction_id FROM records)').fetchone()[0]
    recent_signals=[]
    for r in db.execute('SELECT id,prediction_id,telegram_message_id,asset,model_version,created,due,status,reason,outcome_json,ack_latency,identity_json FROM records ORDER BY created DESC,id DESC LIMIT 20'):
        record_id,pid,message_id,asset,version,formed,due,state,reason,outcome,latency,identity=r
        proof=json.loads(identity);prediction=proof.get('source_prediction') or {}
        recent_signals.append(dict(record_id=record_id,prediction_id=pid,telegram_message_id=message_id,asset=asset,model_version=version,created=formed,due=due,status=state,reason=reason,ack_latency=latency,direction=prediction.get('direction'),outcome=json.loads(outcome) if outcome else None))
    guards=_guards(db,now,budget)
    mature_pending=db.execute("SELECT COUNT(*) FROM records WHERE status='PENDING' AND due+7<=?",(now,)).fetchone()[0]
    return dict(version=VERSION,source_key=key,source_identity=_meta(db,'identity')['source'],as_of=now,account_profit=False,eligible_for_live=False,
                source_scope='acknowledged_SENT_message_forecasts_not_shadow_or_account_trades',windows=windows,
                equity_curve=windows['7d']['equity_curve'],recent_signals=recent_signals,pair_hours=pair_hours,pair_hours_truncated=len(groups)>1000,
                delivery_attempts=attempts,sent_without_prediction_24h=notices,
                message_categories_24h=inventory,service_dispatch_24h=service,
                coverage=dict(total=sum(counts.values()),status_counts=counts,reason_counts=reasons,
                    unique_forecasts=unique,duplicate_deliveries=sum(counts.values())-unique,mature_pending=mature_pending),
                guards=guards,pause_policy=dict(min_samples=MIN_SAMPLE,window=ROLLING_WINDOW,max_drawdown_units=MAX_DRAWDOWN,
                    automatic_resume=False,manual_reset_does_not_override_decision_gate=True),
                drawdown_scope='one_unit_per_resolved_unique_forecast_grouped_by_due_not_account_drawdown',
                latency_scope='created_to_Telegram_API_ack_upper_bound_not_phone_arrival',additional_costs='unknown_not_subtracted')


def render_report(status,metrics):
    lines=['# Результаты отправленных Telegram-прогнозов','',
           'Состояние: '+status['state']+'. Учитываются сообщения с положительным подтверждением Telegram.',
           'Это не статистика PAPER-записи и не исполненные брокерские сделки. UNKNOWN не считается доставкой.',
           'SENT без проверяемой квитанции остаётся в знаменателе покрытия и имеет явную причину отклонения.','',
           '| Окно | Исходы | WIN / LOSS / TIE | Ожидают | Отклонены | EV, ед. ставки | PF | Макс. просадка |',
           '|---|---:|---|---:|---:|---:|---:|---:|']
    fmt=lambda v:'н/д' if v is None else f'{v:.5f}'
    for name,row in metrics['windows'].items():
        lines.append(f"| {name} | {row['n']} | {row['wins']} / {row['losses']} / {row['ties']} | {row['pending']} | {row['rejected']} | {fmt(row['unit_ev'])} | {fmt(row['profit_factor'])} | {fmt(row['max_drawdown'])} |")
    latency=metrics['windows']['7d']['latency']
    inventory=metrics.get('message_categories_24h',{})
    service=metrics.get('service_dispatch_24h')
    lines+=['','Сообщения этого источника за 24 часа: '
            f"с ID прогноза — {inventory.get('forecast','н/д')}; наблюдения о скачке — {inventory.get('emergency_observation','н/д')}; "
            f"неустановленный тип — {inventory.get('unknown','н/д')}.",
            'Сообщение с ID прогноза не равнозначно проверенному исходу или брокерской сделке.',
            ('Служебные объявления бота по всем источникам отдельно: '+str(service['acknowledged'])+'. Они не включены в прогнозы.'
             if service else 'Служебные объявления: отдельный журнал недоступен; число не принимается за ноль.'),
            '',f"Задержка до подтверждения Telegram: n={latency['n']}, p50={fmt(latency['p50'])} с, p95={fmt(latency['p95'])} с. Это верхняя оценка времени приёма API, не появления на телефоне.",
            'WIN = фактическая выплата / 100, LOSS = −1, TIE = 0. Единичная доходность и просадка не являются долларами или балансом счёта.',
            'Одновременные экспирации сложены в один блок. Дополнительные издержки неизвестны и не вычитались.',
            'Отрицательное среднее или просадка после достаточной выборки, а также зрелые неизвестные исходы защёлкивают паузу в своём инструменте/версии.',
            'Команда /resume не снимает эту паузу. Явный reset-pause создаёт новую границу наблюдения после ручной оценки и не отменяет основной DecisionGate.',
            'Почасовые группы описательные: их нельзя автоматически выбирать по лучшей исторической доходности.']
    return '\n'.join(lines)+'\n'


def run_cycle(folder,*,root=None,now=None,batch_size=256,budget_seconds=10):
    now=time.time() if now is None else now
    if not _number(now) or now<=0:raise ValueError('Positive finite now required')
    if type(batch_size) is not int or not 1<=batch_size<=1024:raise ValueError('batch_size must be 1..1024')
    if not _number(budget_seconds) or not 0<budget_seconds<=60:raise ValueError('budget must be in (0,60]')
    folder=Path(folder).resolve();root=Path(root or data_folder()).resolve()
    output=folder/'telegram_analytics'
    status=dict(version=VERSION,state='starting',mode='ACKNOWLEDGED_TELEGRAM_FORECAST_ANALYTICS',
                at_utc=datetime.fromtimestamp(now,timezone.utc).isoformat(),evaluated_at=now,
                running=True,pid=os.getpid(),orders=0,trading_enabled=False,source_read_only=True)
    # Do not publish even an error status through a directory link into the
    # collector's namespace.  Its own status must remain untouched.
    if output.is_symlink():return dict(status,state='unavailable',error_code='TELEGRAM_ANALYTICS_OUTPUT_LINK')
    output.mkdir(parents=True,exist_ok=True)
    lock=InstanceLock(output/'cycle.lock')
    if not lock.acquire():return dict(status,state='busy',error_code='TELEGRAM_ANALYTICS_CYCLE_BUSY')
    budget=_Budget(output/STOP,budget_seconds);db=ledger=source=None
    try:
        source_path=folder/'analysis.sqlite3';ledger_path=root/'telegram/delivery.sqlite3'
        status['source_key']=source_key(source_path)
        if not source_path.is_file() or not ledger_path.is_file():
            status.update(state='waiting',error_code='WAITING_FOR_SOURCE_OR_DELIVERY_LEDGER');return status
        if source_path.samefile(ledger_path):raise ValueError('SOURCE_AND_DELIVERY_MUST_DIFFER')
        _check_owned_database(output,source_path,ledger_path)
        # Pin the ledger snapshot first.  Every forecast referenced by it was
        # committed before its delivery; the later source snapshot can see it.
        # The reverse order races a new source commit and can invent missing
        # forecasts solely because the two databases were observed out of order.
        ledger=_readonly(ledger_path,budget)
        max_id=ledger.execute('SELECT COALESCE(MAX(rowid),0) FROM deliveries').fetchone()[0]
        source=_readonly(source_path,budget)
        db=sqlite3.connect(output/'audit.sqlite3',timeout=.5)
        db.set_progress_handler(lambda:int(budget.cancelled()),1000)
        _schema(db)
        key=_bind(db,source,ledger_path,source_path);cursor=_meta(db,'cursor',0)
        previous_asof=_meta(db,'last_observed_at',now)
        if now<previous_asof-1e-6:
            status.update(state='unavailable',error_code='TELEGRAM_ANALYTICS_CLOCK_ROLLBACK');return status
        with db:_put(db,'last_observed_at',max(now,previous_asof))
        if max_id<cursor:raise ValueError('DELIVERY_LEDGER_TRUNCATED')
        # A permanently ambiguous early request must not starve later rowids
        # whose transport subsequently committed SENT/UNKNOWN.
        pending_cursor=_meta(db,'pending_scan_cursor',0)
        if type(pending_cursor) is not int or pending_cursor<0:raise ValueError('INVALID_PENDING_SCAN_CURSOR')
        old=db.execute("SELECT ledger_rowid FROM attempts WHERE status='SENDING' AND ledger_rowid>? ORDER BY ledger_rowid LIMIT ?",(pending_cursor,batch_size)).fetchall()
        if not old:
            old=db.execute("SELECT ledger_rowid FROM attempts WHERE status='SENDING' ORDER BY ledger_rowid LIMIT ?",(batch_size,)).fetchall()
        for (rid,) in old:
            budget.check()
            row=ledger.execute('SELECT rowid,batch,created,status,message_id,ids FROM deliveries WHERE rowid=? AND source=?',(rid,key)).fetchone()
            if row is None:raise ValueError('PENDING_DELIVERY_REMOVED')
            _copy_attempt(db,ledger,source,row,key,now,budget)
            with db:_put(db,'pending_scan_cursor',rid)
        rows=ledger.execute('SELECT rowid,batch,created,status,message_id,ids,source FROM deliveries WHERE rowid>? ORDER BY rowid LIMIT ?',(cursor,batch_size)).fetchall()
        for row in rows:
            budget.check()
            if row[-1]==key:_copy_attempt(db,ledger,source,row[:-1],key,now,budget)
            else:
                with db:_put(db,'cursor',row[0])
        pending=db.execute("SELECT id FROM records WHERE status='PENDING' AND due+7<=? ORDER BY due,id LIMIT ?",(now,batch_size)).fetchall()
        for (record_id,) in pending:_resolve(db,ledger,source,record_id,key,now,budget)
        _message_inventory(db,ledger,now,batch_size,budget)
        budget.check();metrics=build_metrics(db,key,now,budget);budget.check()
        remaining=max_id>_meta(db,'cursor',0) or metrics['coverage']['mature_pending']>0
        status.update(state='partial' if remaining else 'ready',cursor_id=_meta(db,'cursor',0),source_max_id=max_id,
                      coverage=metrics['coverage'],paused_scopes=sum(v['paused'] for v in metrics['guards']),elapsed_seconds=time.monotonic()-(budget.deadline-budget_seconds))
        atomic_json(output/'metrics.json',metrics)
        _atomic_write(output/'report.md',render_report(status,metrics))
        return status
    except _Cancelled as error:
        status.update(state='partial',error_code=str(error));return status
    except (OSError,ValueError,TypeError,KeyError,sqlite3.Error):
        code=budget.reason or 'TELEGRAM_ANALYTICS_DATA_UNAVAILABLE'
        status.update(state='partial' if budget.reason else 'unavailable',error_code=code);return status
    finally:
        for connection in (db,ledger,source):
            if connection is not None:connection.close()
        atomic_json(output/'status.json',status)
        lock.close()


def _read_json(path):
    if path.is_symlink() or path.stat().st_size>MAX_JSON:raise ValueError('Status too large or linked')
    with path.open('rb') as stream:raw=stream.read(MAX_JSON+1)
    if len(raw)>MAX_JSON:raise ValueError('Status too large')
    def reject_constant(value):raise ValueError('Non-finite JSON')
    value=json.loads(raw.decode('utf-8-sig'),parse_constant=reject_constant)
    if not isinstance(value,dict):raise ValueError('Status is not an object')
    return value


def read_guard(folder,now,asset=None,model_version=None):
    """Fresh complete analytics is necessary, never sufficient, for a signal."""
    result=dict(eligible=False,reason_codes=['DELIVERED_ANALYTICS_UNAVAILABLE'],source_key=None,asset=asset,model_version=model_version)
    if not _number(now) or now<=0:return result
    folder=Path(folder).resolve();output=folder/'telegram_analytics'
    try:
        status=_read_json(output/'status.json');metrics=_read_json(output/'metrics.json')
        key=source_key(folder/'analysis.sqlite3');result['source_key']=key
        if model_version is not None and model_version!=RULE_VERSION:
            result['reason_codes']=['DELIVERED_ANALYTICS_MODEL_VERSION_MISMATCH'];return result
        if metrics.get('version')!=VERSION or status.get('version')!=VERSION or metrics.get('source_identity')!=_identity(folder/'analysis.sqlite3'):
            result['reason_codes']=['DELIVERED_ANALYTICS_SOURCE_IDENTITY_MISMATCH'];return result
        if status.get('source_key')!=key or metrics.get('source_key')!=key:
            result['reason_codes']=['DELIVERED_ANALYTICS_SOURCE_MISMATCH'];return result
        stamp=status.get('evaluated_at');metric_time=metrics.get('as_of')
        if not _number(stamp) or not _number(metric_time) or abs(stamp-metric_time)>1e-6:
            result['reason_codes']=['DELIVERED_ANALYTICS_GENERATION_MISMATCH'];return result
        if not all(_number(v) and 0<=now-v<=90 for v in (stamp,metric_time)):
            result['reason_codes']=['DELIVERED_ANALYTICS_STALE'];return result
        coverage=metrics.get('coverage')
        if (not isinstance(coverage,dict) or type(coverage.get('total')) is not int or coverage['total']<0 or
                type(coverage.get('mature_pending')) is not int or not 0<=coverage['mature_pending']<=coverage['total']):
            return result
        if status.get('state') not in ('ready','empty') or coverage['mature_pending']:
            result['reason_codes']=['DELIVERED_ANALYTICS_INCOMPLETE'];return result
        guards=metrics.get('guards')
        if (not isinstance(guards,list) or (coverage['total']>0 and not guards) or
                any(not isinstance(g,dict) or type(g.get('paused')) is not bool or
                    type(g.get('n')) is not int or g['n']<0 or not isinstance(g.get('reason'),str) or
                    not isinstance(g.get('asset'),str) or not isinstance(g.get('model_version'),str) or
                    (g['n']>0 and (not _number(g.get('unit_ev')) or
                                   not _number(g.get('max_drawdown')) or g['max_drawdown']<0))
                    for g in guards)):
            return result
        matching=[g for g in guards if (asset is None or g.get('asset') in (asset,'*')) and
                  (model_version is None or g.get('model_version') in (model_version,'*'))]
        if any(g.get('paused') is True for g in matching):
            result['reason_codes']=sorted({g.get('reason','DELIVERED_AUTOPAUSE') for g in matching if g.get('paused') is True})
            return result
        if any(g['n']>=MIN_SAMPLE and (g['unit_ev']<=0 or g['max_drawdown']>=MAX_DRAWDOWN) for g in matching):
            result['reason_codes']=['DELIVERED_ANALYTICS_GUARD_INCONSISTENT'];return result
        result.update(eligible=True,reason_codes=['DELIVERED_ROLLING_ACCEPTABLE'] if any(g.get('n',0)>=MIN_SAMPLE for g in matching) else ['DELIVERED_BOOTSTRAP_UNDER_MIN_SAMPLE'])
        return result
    except (OSError,ValueError,TypeError,KeyError):return result


def reset_pause(folder,asset,model_version,*,now=None):
    """Explicit manual reevaluation marker; /resume must never call this."""
    now=time.time() if now is None else now
    if not _number(now) or now<=0 or not isinstance(asset,str) or not isinstance(model_version,str):raise ValueError('Valid explicit pause scope required')
    if re.fullmatch(r'[A-Za-z0-9_./#*\-]{1,128}',asset) is None or re.fullmatch(r'[A-Za-z0-9_*\-]{1,128}',model_version) is None:raise ValueError('Invalid pause scope')
    output=Path(folder).resolve()/'telegram_analytics'
    if not (output/'audit.sqlite3').is_file():raise ValueError('Existing analytics database required')
    _check_owned_database(output,Path(folder).resolve()/'analysis.sqlite3')
    lock=InstanceLock(output/'cycle.lock')
    if not lock.acquire():raise ValueError('Analytics cycle is busy; retry explicit reset')
    try:
        with closing(sqlite3.connect(output/'audit.sqlite3',timeout=.5)) as db, db:
            row=db.execute('SELECT started_at,reset_cutoff FROM pauses WHERE asset=? AND model_version=?',(asset,model_version)).fetchone()
            if row is None or now<max(row):raise ValueError('Existing pause and monotonic cutoff required')
            db.execute('UPDATE pauses SET active=0,reason=?,reset_cutoff=? WHERE asset=? AND model_version=?',('MANUAL_REEVALUATION_RESET',now,asset,model_version))
            db.execute('INSERT INTO pause_resets(asset,model_version,reset_at,action) VALUES (?,?,?,?)',(asset,model_version,now,'MANUAL_REEVALUATION_RESET_NO_GATE_BYPASS'))
        return dict(asset=asset,model_version=model_version,reset_cutoff=now,decision_gate_still_required=True)
    finally:lock.close()


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--folder',type=Path,required=True);parser.add_argument('--root',type=Path)
    parser.add_argument('--deadline',type=float);parser.add_argument('--once',action='store_true')
    parser.add_argument('--stop',action='store_true');parser.add_argument('--batch-size',type=int,default=256)
    parser.add_argument('--budget-seconds',type=float,default=10)
    parser.add_argument('--reset-pause',nargs=2,metavar=('ASSET','MODEL_VERSION'))
    args=parser.parse_args(argv);folder=args.folder.resolve();output=folder/'telegram_analytics';output.mkdir(parents=True,exist_ok=True)
    if args.stop:(output/STOP).touch();return 0
    if args.reset_pause:
        print(json.dumps(reset_pause(folder,*args.reset_pause),ensure_ascii=False));return 0
    start=time.time();deadline=args.deadline if args.deadline is not None else start+43200
    if not _number(deadline) or not start<deadline<=start+43200:parser.error('Bounded twelve-hour deadline required')
    lock=InstanceLock(output/'worker.lock')
    if not lock.acquire():return 3
    stop=output/STOP;stop.unlink(missing_ok=True);end=time.monotonic()+(deadline-start);latest=None
    try:
        while not stop.exists() and time.monotonic()<end:
            latest=run_cycle(folder,root=args.root,batch_size=args.batch_size,budget_seconds=args.budget_seconds)
            if args.once:return 1 if latest['state']=='unavailable' else 0
            until=min(end,time.monotonic()+CYCLE_INTERVAL)
            while not stop.exists() and time.monotonic()<until:time.sleep(min(.2,max(0,until-time.monotonic())))
        latest=latest or dict(version=VERSION)
        latest.update(state='stopped' if stop.exists() else 'finished',running=False,at_utc=datetime.now(timezone.utc).isoformat())
        atomic_json(output/'status.json',latest);return 0
    finally:lock.close()


if __name__=='__main__':raise SystemExit(main())
