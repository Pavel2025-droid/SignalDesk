"""Incremental, causally replayed examples for the separate shadow learner.

The broker research database is opened read-only. Samples and one exclusion per
consumed prediction live in the learner's own database. This is a bounded ID
bootstrap, explicitly not a complete audit of the historical archive.
"""
from __future__ import annotations

from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3

from . import model_validation as mv

DATA_VERSION = 'verified_sma_meta_features_v1'
MAX_BATCH_SIZE = 512
MAX_QUOTES_PER_EXAMPLE = 20000
PENDING_GRACE_SECONDS = 300
PREDICTION_COLUMNS = ('id','asset','model','created','due','entry_ts','entry','direction',
                      'status','exit','outcome','model_version')
_SCRATCH_SCHEMA = '''
CREATE TABLE predictions(id INTEGER PRIMARY KEY,asset TEXT,model TEXT,created REAL,due REAL,
 entry_ts REAL,entry REAL,direction TEXT,status TEXT,exit REAL,outcome TEXT,model_version TEXT);
CREATE TABLE quotes(asset TEXT,ts REAL,price REAL,kind TEXT,received REAL,PRIMARY KEY(asset,ts));
'''


def _hash(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),
                                    ensure_ascii=False,allow_nan=False).encode()).hexdigest()


def _raw_hash(row):
    # repr also preserves invalid bytes/types so that a corrupt anchor cannot
    # accidentally look like its repaired replacement at the same source ID.
    return hashlib.sha256(repr(tuple(row)).encode('utf-8')).hexdigest()


def _anchor(row,kind=None):
    # A late broker result may legitimately settle a previously excluded open
    # prediction. Freeze its formation identity, not its unresolved status.
    kind=kind or ('closed' if row[8]=='CLOSED' else 'formation')
    values=row if kind=='closed' else tuple(row[index] for index in (0,1,2,3,4,5,6,7,11))
    return kind+':'+_raw_hash(values)


def ensure_schema(db):
    if db.in_transaction:
        raise ValueError('Learning schema requires a clean state transaction')
    db.executescript('''
      CREATE TABLE IF NOT EXISTS learning_sources(
        source_key TEXT PRIMARY KEY,path TEXT NOT NULL,identity TEXT NOT NULL,
        protocol_hash TEXT NOT NULL,data_version TEXT NOT NULL,
        bootstrap_start_id INTEGER NOT NULL,cursor_id INTEGER NOT NULL,
        anchor_hash TEXT,total_processed INTEGER NOT NULL DEFAULT 0,
        total_valid INTEGER NOT NULL DEFAULT 0,total_excluded INTEGER NOT NULL DEFAULT 0,
        last_asof REAL NOT NULL);
      CREATE TABLE IF NOT EXISTS learning_examples(
        source_key TEXT NOT NULL,prediction_id INTEGER NOT NULL,asset TEXT NOT NULL,
        created REAL NOT NULL,due REAL NOT NULL,x_json TEXT NOT NULL,y INTEGER NOT NULL,
        payout REAL NOT NULL,proof_sha256 TEXT NOT NULL,evidence_json TEXT NOT NULL,
        verified_at REAL NOT NULL,PRIMARY KEY(source_key,prediction_id));
      CREATE INDEX IF NOT EXISTS learning_example_time ON learning_examples(created,prediction_id);
      CREATE TABLE IF NOT EXISTS learning_exclusions(
        source_key TEXT NOT NULL,prediction_id INTEGER NOT NULL,reason TEXT NOT NULL,
        raw_sha256 TEXT NOT NULL,asof REAL NOT NULL,PRIMARY KEY(source_key,prediction_id));
    ''')


def _protocol(db,now):
    row=db.execute('SELECT registered_at,parameters_hash,validation_start,min_samples '
                   'FROM model_protocols WHERE model=? AND version=?',
                   (mv.MODEL,mv.MODEL_VERSION)).fetchone()
    if row is None:
        raise ValueError('LEARNING_PROTOCOL_NOT_REGISTERED')
    registered,parameters,start,minimum=row
    if (parameters!=mv.PARAMETERS_HASH or mv.number(registered) is None
            or mv.number(start) is None or not 0<=registered<=start<=now
            or type(minimum) is not int or minimum<100):
        raise ValueError('LEARNING_PROTOCOL_MISMATCH')
    return dict(model=mv.MODEL,version=mv.MODEL_VERSION,registered_at=registered,
                parameters_hash=parameters,validation_start=start,min_samples=minimum,
                replay_rule=mv.REPLAY_RULE_VERSION,data_version=DATA_VERSION)


def _payout(db,asset,created):
    rows=db.execute('SELECT ts,payout,available,time60 FROM asset_payout_events '
                    'WHERE asset=? AND ts<=? ORDER BY ts DESC LIMIT 33',(asset,created)).fetchall()
    if not rows:return None,'PAYOUT_UNKNOWN'
    stamp=rows[0][0]
    latest=[tuple(row[1:]) for row in rows if row[0]==stamp]
    if len(latest)>32 or len(set(latest))!=1:return None,'PAYOUT_CONFLICT'
    payout,available,time60=latest[0]
    if mv.number(stamp) is None or mv.number(payout) is None or not 0<payout<=100:
        return None,'PAYOUT_UNKNOWN'
    if available!=1 or time60!=1:return None,'ASSET_UNAVAILABLE_AT_FORMATION'
    return float(payout),None


def _features(record):
    closes=record['evidence'].get('formation_closes_10')
    if (not isinstance(closes,list) or len(closes)!=10
            or any(mv.number(v) is None or v<=0 for v in closes)):
        return None
    sign=1 if record['direction']=='call' else -1
    try:
        short=math.fsum(closes[:3])/3
        long=math.fsum(closes)/10
        movement=math.fsum(abs(a-b) for a,b in zip(closes,closes[1:]))
        x=[sign*(short-long)/long*10000,
           sign*(closes[0]/closes[1]-1)*10000,
           sign*(closes[0]/closes[4]-1)*10000,
           math.fsum(abs(a/b-1) for a,b in zip(closes,closes[1:]))/9*10000,
           min(1.,abs(closes[0]-closes[-1])/movement) if movement else 0.,float(sign)]
        return x if all(math.isfinite(v) and abs(v)<=100000000 for v in x) else None
    except (OverflowError,ZeroDivisionError):return None


def _example(source,row,now,check):
    item=dict(zip(PREDICTION_COLUMNS,row))
    check()
    if not isinstance(item['asset'],str) or not re.fullmatch(r'[A-Za-z0-9_./#-]{1,64}',item['asset']):
        return None,'INVALID_ASSET'
    if any(mv.number(item[k]) is None for k in ('created','due','entry_ts','entry')):
        return None,'INVALID_NUMERIC'
    if item['created']<0 or abs(item['due']-item['created']-60)>1e-6:
        return None,'INVALID_HORIZON'
    first=int(item['created']//60)*60-600
    raw=source.execute('SELECT asset,ts,price,kind,received FROM quotes '
        'WHERE asset=? AND ts>=? AND ts<=? ORDER BY ts LIMIT ?',
        (item['asset'],first,item['due']+5,MAX_QUOTES_PER_EXAMPLE+1)).fetchall()
    check()
    if len(raw)>MAX_QUOTES_PER_EXAMPLE:return None,'QUOTE_WINDOW_LIMIT'
    # Do not let the generic replay's numeric filtering skip a bad first exit
    # tick in favour of a later price. Strict first settlement is mandatory here.
    exit_tick=next((q for q in raw if q[3]=='stream' and mv.number(q[1]) is not None
                    and q[1]>=item['due']),None)
    if exit_tick is not None and (mv.number(exit_tick[2]) is None or exit_tick[2]<=0
            or mv.number(exit_tick[4]) is None or not exit_tick[1]<=exit_tick[4]<=min(now,item['due']+5)):
        return None,'INVALID_FIRST_SETTLEMENT'
    scratch=sqlite3.connect(':memory:')
    try:
        scratch.executescript(_SCRATCH_SCHEMA)
        scratch.execute('INSERT INTO predictions VALUES ('+','.join('?' for _ in row)+')',row)
        scratch.executemany('INSERT INTO quotes VALUES (?,?,?,?,?)',raw)
        scratch.set_progress_handler(lambda: _progress(check),1000)
        replay=mv.replay_predictions(scratch,now,window_seconds=max(1,now-item['created']+1),
                                     max_predictions=1,include_evidence=True)
        check()
    finally:scratch.close()
    if not replay['records']:
        return None,replay['rejections'][0]['reason'] if replay['rejections'] else 'REPLAY_UNAVAILABLE'
    verified=replay['records'][0]
    x=_features(verified)
    if x is None:return None,'INVALID_FORMATION_FEATURES'
    payout,reason=_payout(source,item['asset'],item['created'])
    if reason:return None,reason
    evidence=verified['evidence']
    proof=dict(source_prediction_sha256=_raw_hash(row),data_version=DATA_VERSION,
               parameters_hash=mv.PARAMETERS_HASH,replay_rule=mv.REPLAY_RULE_VERSION,
               formation_closes_10=evidence['formation_closes_10'],
               entry_received=evidence['entry_stream_received'],
               settlement_ts=evidence['settlement_ts'],settlement_received=evidence['settlement_received'],
               settlement_price=evidence['settlement_price'],payout=payout,x=x,
               verified_outcome=verified['verified_outcome'])
    return dict(id=item['id'],asset=item['asset'],created=item['created'],due=item['due'],
                x=x,y=int(verified['verified_outcome']=='WIN'),payout=payout,
                proof_sha256=_hash(proof),evidence=proof),None


def _progress(check):
    check()
    return 0


def collect(source_path,state_db,now,*,batch_size=128,bootstrap_rows=20000,check=lambda:None):
    if mv.number(now) is None or now<0:raise ValueError('Finite nonnegative now required')
    if type(batch_size) is not int or not 1<=batch_size<=MAX_BATCH_SIZE:
        raise ValueError('batch_size must be 1..512')
    if type(bootstrap_rows) is not int or not 1<=bootstrap_rows<=100000:
        raise ValueError('bootstrap_rows must be 1..100000')
    if state_db.in_transaction:raise ValueError('collect requires a clean state transaction')
    ensure_schema(state_db)
    path=Path(source_path).expanduser().resolve(strict=True)
    stat=path.stat()
    identity=json.dumps(dict(device=stat.st_dev,inode=stat.st_ino),sort_keys=True)
    key=_hash(dict(path=os.path.normcase(str(path))))
    source=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=2)
    try:
        source.execute('PRAGMA query_only=ON')
        source.set_progress_handler(lambda:_progress(check),1000)
        source.execute('BEGIN')
        check()
        protocol=_protocol(source,now)
        phash=_hash(protocol)
        cols={r[1] for r in source.execute('PRAGMA table_info(predictions)')}
        quote_cols={r[1] for r in source.execute('PRAGMA table_info(quotes)')}
        if not set(PREDICTION_COLUMNS)<=cols or not {'asset','ts','price','kind','received'}<=quote_cols:
            raise ValueError('LEARNING_SOURCE_SCHEMA_UNSUPPORTED')
        maximum=source.execute('SELECT COALESCE(MAX(id),0) FROM predictions').fetchone()[0]
        if type(maximum) is not int or maximum<0:raise ValueError('Invalid source ID range')
        existing=state_db.execute('SELECT source_key FROM learning_sources').fetchall()
        if existing and any(row[0]!=key for row in existing):raise ValueError('LEARNING_SOURCE_CHANGED')
        saved=state_db.execute('SELECT identity,protocol_hash,data_version,bootstrap_start_id,cursor_id,'
            'anchor_hash,total_processed,total_valid,total_excluded,last_asof '
            'FROM learning_sources WHERE source_key=?',(key,)).fetchone()
        if saved:
            old_identity,old_protocol,version,bootstrap,cursor,anchor,total,valid,rejected,old_asof=saved
            if old_identity!=identity or old_protocol!=phash or version!=DATA_VERSION:
                raise ValueError('LEARNING_SOURCE_IDENTITY_OR_PROTOCOL_CHANGED')
            if maximum<cursor or now<old_asof:raise ValueError('LEARNING_SOURCE_REWOUND')
            if anchor is not None:
                previous=source.execute('SELECT '+','.join(PREDICTION_COLUMNS)+' FROM predictions WHERE id=?',(cursor,)).fetchone()
                if previous is None or _anchor(previous,anchor.split(':',1)[0])!=anchor:
                    raise ValueError('LEARNING_SOURCE_ANCHOR_CHANGED')
        else:
            bootstrap=cursor=max(0,maximum-bootstrap_rows)
            anchor=None;total=valid=rejected=0
        # IDs from one predict() transaction share a formation timestamp.
        # A bounded cold start can bisect that set. Never train on its tail.
        prior=source.execute('SELECT created FROM predictions WHERE id<=? '
                             'ORDER BY id DESC LIMIT 1',(bootstrap,)).fetchone() if bootstrap else None
        partial_start=mv.number(prior[0]) if prior else None
        rows=source.execute('SELECT '+','.join(PREDICTION_COLUMNS)+' FROM predictions WHERE id>? '
                             'ORDER BY id LIMIT ?',(cursor,batch_size)).fetchall()
        accepted=[];exclusions=[];pending=None
        for row in rows:
            check()
            item=dict(zip(PREDICTION_COLUMNS,row));created=mv.number(item['created']);due=mv.number(item['due'])
            reason=None
            if item['model']!=mv.MODEL or item['model_version']!=mv.MODEL_VERSION:
                reason='MODEL_OR_VERSION_UNREGISTERED'
            elif created is None or due is None:reason='INVALID_NUMERIC'
            elif created<protocol['validation_start']:reason='PRE_REGISTRATION'
            elif created==partial_start:reason='PARTIAL_BOOTSTRAP_GROUP'
            elif abs(due-created-60)>1e-6 or created<0:reason='INVALID_HORIZON'
            elif created>now+5:reason='CREATION_IN_FUTURE'
            elif due+5>now or (item['status']=='PENDING' and now<due+PENDING_GRACE_SECONDS):
                pending=item['id'];break
            elif item['status']=='PENDING':reason='PENDING_AFTER_TIMEOUT'
            elif item['status']!='CLOSED':reason='NOT_CLOSED'
            else:
                example,reason=_example(source,row,now,check)
                if example is not None:accepted.append(example)
            if reason:exclusions.append((key,item['id'],reason,_raw_hash(row),now))
            cursor=item['id'];anchor=_anchor(row)
        check()
        # Read both sides from the same source snapshot, including after a
        # restart or when a pending outcome prevented the cursor from moving.
        incomplete=None
        if bootstrap<cursor<maximum:
            left=source.execute('SELECT created FROM predictions WHERE id=?',(cursor,)).fetchone()
            right=source.execute('SELECT created FROM predictions WHERE id>? ORDER BY id LIMIT 1',
                                 (cursor,)).fetchone()
            if left and right and left[0]==right[0]:
                incomplete=mv.number(left[0])
        counts=Counter(r[2] for r in exclusions)
        processed=len(accepted)+len(exclusions)
        with state_db:
            if not saved:
                state_db.execute('INSERT INTO learning_sources VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
                    (key,str(path),identity,phash,DATA_VERSION,bootstrap,bootstrap,None,0,0,0,now))
            for item in accepted:
                state_db.execute('INSERT INTO learning_examples VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                    (key,item['id'],item['asset'],item['created'],item['due'],json.dumps(item['x']),
                     item['y'],item['payout'],item['proof_sha256'],json.dumps(item['evidence'],sort_keys=True),now))
            state_db.executemany('INSERT INTO learning_exclusions VALUES (?,?,?,?,?)',exclusions)
            state_db.execute('UPDATE learning_sources SET cursor_id=?,anchor_hash=?,total_processed=?,total_valid=?,'
                'total_excluded=?,last_asof=? WHERE source_key=?',
                (cursor,anchor,total+processed,valid+len(accepted),rejected+len(exclusions),now,key))
            withheld=0 if incomplete is None else state_db.execute(
                'SELECT COUNT(*) FROM learning_examples WHERE created>=?',(incomplete,)).fetchone()[0]
            check()
        return dict(state='waiting' if not processed else 'ready',source_key=key,data_version=DATA_VERSION,
                    incomplete_created=incomplete,withheld_valid=withheld,
                    processed=processed,accepted=len(accepted),excluded=dict(counts),pending_id=pending,
                    cursor_id=cursor,bootstrap_start_id=bootstrap,bootstrap_rows=bootstrap_rows,
                    full_archive_audit=False,total_processed=total+processed,total_valid=valid+len(accepted),
                    total_excluded=rejected+len(exclusions),source_max_id=maximum,
                    parameters_hash=mv.PARAMETERS_HASH,replay_rule=mv.REPLAY_RULE_VERSION)
    except sqlite3.Error:
        # sqlite3 converts exceptions in progress callbacks to "interrupted".
        # Re-run the caller's persistent deadline/stop check outside SQLite so
        # the worker receives its original cancellation and no checkpoint moves.
        check()
        raise
    finally:source.close()


def load_samples(db,max_samples=10000,*,before=None):
    """Return recent complete joint-time groups, never a partial oldest group."""
    if type(max_samples) is not int or not 1<=max_samples<=10000:
        raise ValueError('max_samples must be 1..10000')
    if before is not None and mv.number(before) is None:
        raise ValueError('Finite formation boundary required')
    where,args=(' WHERE created<?',(before,)) if before is not None else ('',())
    rows=db.execute('SELECT source_key,prediction_id,asset,created,due,x_json,y,payout,proof_sha256 '
        'FROM learning_examples'+where+' ORDER BY created DESC,prediction_id DESC LIMIT ?',
        (*args,max_samples+1)).fetchall()
    sentinel=rows[max_samples] if len(rows)>max_samples else None
    rows=rows[:max_samples]
    if sentinel is not None and rows and sentinel[3]==rows[-1][3]:
        # A joint formation time can contain many correlated assets. Removing
        # only some of them would hide the incomplete boundary from the trainer.
        boundary=sentinel[3]
        rows=[row for row in rows if row[3]!=boundary]
    return sorted([dict(source_key=r[0],id=r[1],asset=r[2],created=r[3],due=r[4],x=json.loads(r[5]),
                        y=r[6],payout=r[7],proof_sha256=r[8],evidence_hash=r[8]) for r in rows],
                  key=lambda r:(r['created'],r['id']))
