"""Append-only paper forecasts captured before expiry, never a trade executor.

The collector only enqueues immutable descriptors. A bounded daemon reads the
source through its own read-only connection and records complete individual
receipts; dropped/late/busy work never becomes a retrospective live forecast.
"""
from __future__ import annotations

from collections import Counter, OrderedDict
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import queue
import sqlite3
import threading
import time

from . import learning_data, learning_model, model_validation, shadow_forward, shadow_frames
from .atomic_status import atomic_json
from .model_artifacts import load_artifact as _load_artifact

VERSION = 'live_shadow_receipt_v1'
POLICY_MIN_PAYOUT = 92.0
MAX_FORECASTS = 256
ASYNC_CAPTURE_SECONDS = 1.5
MAX_CAPTURE_SECONDS = 2.0
_MODELS = OrderedDict()
_QUEUE = queue.Queue(maxsize=4)
_THREAD = None
_GUARD = threading.Lock()
_QUEUE_DROPS = Counter()

SCHEMA = '''
CREATE TABLE IF NOT EXISTS receipts(
 id INTEGER PRIMARY KEY, source_key TEXT NOT NULL,prediction_id INTEGER NOT NULL,
 model_id TEXT NOT NULL,created REAL NOT NULL,due REAL NOT NULL,recorded_at REAL NOT NULL,
 payload_json TEXT NOT NULL,receipt_sha256 TEXT NOT NULL,
 UNIQUE(source_key,prediction_id,model_id));
CREATE INDEX IF NOT EXISTS shadow_receipt_time ON receipts(created,id);
CREATE TABLE IF NOT EXISTS receipt_commits(
 receipt_id INTEGER PRIMARY KEY,committed_at REAL NOT NULL,valid INTEGER NOT NULL,reason TEXT NOT NULL);
CREATE TRIGGER IF NOT EXISTS receipt_no_update BEFORE UPDATE ON receipts
 BEGIN SELECT RAISE(ABORT,'shadow receipts are immutable'); END;
CREATE TRIGGER IF NOT EXISTS receipt_no_delete BEFORE DELETE ON receipts
 BEGIN SELECT RAISE(ABORT,'shadow receipts are immutable'); END;
CREATE TRIGGER IF NOT EXISTS seal_no_update BEFORE UPDATE ON receipt_commits
 BEGIN SELECT RAISE(ABORT,'shadow seals are immutable'); END;
CREATE TRIGGER IF NOT EXISTS seal_no_delete BEFORE DELETE ON receipt_commits
 BEGIN SELECT RAISE(ABORT,'shadow seals are immutable'); END;
'''


def canonical(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode('utf-8')).hexdigest()


def source_key(path):
    return digest({'path':os.path.normcase(str(Path(path).resolve()))})


def _number(value):
    return type(value) in (int,float) and math.isfinite(value)


def _fair_order(items,key,now):
    """Change sampling opportunity each minute, independently of labels/prices."""
    minute=int(now//60)
    def priority(item):
        if not isinstance(item,dict):return digest([key,minute,'INVALID',repr(item)[:128]])
        return digest([key,minute,str(item.get('asset',''))[:64],repr(item.get('id'))[:128],'capture_order_v1'])
    return sorted(items,key=priority)


class _Skip(ValueError):
    pass


def _artifact(folder, key, identity, clock):
    """Only immutable models named by the committed learner pointer qualify."""
    state=folder/'learning/learning.sqlite3'
    if not state.is_file():raise _Skip('MODEL_NOT_AVAILABLE')
    cached=_MODELS.get(str(folder))
    if cached and 0<=clock()-cached[0]<30:
        artifact,sha,saved_identity=cached[1:]
        if saved_identity!=identity:raise _Skip('SOURCE_FILE_CHANGED')
        return artifact,sha
    with closing(sqlite3.connect(state.as_uri()+'?mode=ro',uri=True,timeout=0)) as db:
        db.execute('PRAGMA query_only=ON')
        meta={k:json.loads(v) for k,v in db.execute('SELECT key,value FROM learning_worker_meta '
              "WHERE key IN ('candidate_id','artifact_sha256')")}
        row=db.execute('SELECT identity FROM learning_sources WHERE source_key=?',(key,)).fetchone()
    if not row or row[0]!=identity:raise _Skip('MODEL_SOURCE_IDENTITY_MISMATCH')
    if not meta.get('candidate_id') or not meta.get('artifact_sha256'):raise _Skip('MODEL_NOT_AVAILABLE')
    artifact=_load_artifact(folder/'learning',meta['candidate_id'],meta['artifact_sha256'])
    if artifact['model']['source_key']!=key:raise _Skip('MODEL_SOURCE_MISMATCH')
    _MODELS[str(folder)]=(clock(),artifact,meta['artifact_sha256'],identity)
    _MODELS.move_to_end(str(folder))
    while len(_MODELS)>16:_MODELS.popitem(last=False)
    return artifact,meta['artifact_sha256']


def _formation(db, forecast, check):
    created=forecast['created'];boundary=int(created//60)*60
    # Features use only the first/last admissible tick of each closed minute.
    # Seek those edges using (asset,ts), rather than fetching every intervening
    # row from the large, time-interleaved quote table. Each seek remains under
    # the connection's SQL progress deadline, including an all-invalid minute.
    # The predicates match the former finite-number/causal Python filter; do
    # not let malformed, historical or late ticks conceal a valid edge.
    edge_sql='''SELECT ts,price,received FROM quotes WHERE asset=? AND ts>=? AND ts<?
        AND kind='stream' AND typeof(ts) IN ('integer','real')
        AND typeof(price) IN ('integer','real') AND price>0 AND price<1e999
        AND typeof(received) IN ('integer','real')
        AND ts<=received AND received<=? AND received-ts<=5 ORDER BY ts '''
    bars=[]
    for i in range(1,11):
        check()
        start=boundary-i*60
        args=(forecast['asset'],start,start+60,created)
        first=db.execute(edge_sql+'ASC LIMIT 1',args).fetchone()
        if first is None or first[0]>start+10:
            raise _Skip('INCOMPLETE_CAUSAL_STREAM_HISTORY')
        last=db.execute(edge_sql+'DESC LIMIT 1',args).fetchone()
        check()
        if last is None or last[0]<start+50:
            raise _Skip('INCOMPLETE_CAUSAL_STREAM_HISTORY')
        bars.append((start,(first,last)))
    closes=[quotes[-1][1] for _,quotes in bars]
    short=math.fsum(closes[:3])/3;long=math.fsum(closes)/10
    expected='call' if short>long else 'put'
    if abs(short-long)/long<.000001 or expected!=forecast['direction']:
        raise _Skip('DIRECTION_REPLAY_MISMATCH')
    x=learning_data._features({'direction':forecast['direction'],'evidence':{'formation_closes_10':closes}})
    if x is None:raise _Skip('FEATURES_INVALID')
    entry=db.execute('SELECT price,kind,received FROM quotes WHERE asset=? AND ts=?',
                     (forecast['asset'],forecast['entry_ts'])).fetchone()
    if (not entry or entry[1]!='stream' or not all(_number(v) for v in (entry[0],entry[2]))
            or not forecast['entry_ts']<=entry[2]<=created or entry[2]-forecast['entry_ts']>5
            or not math.isclose(entry[0],forecast['entry'],rel_tol=1e-10,abs_tol=1e-12)):
        raise _Skip('ENTRY_NOT_KNOWN_STREAM')
    proof=dict(formation_closes_10=closes,bar_starts_10=[start for start,_ in bars],
               first_ts_10=[quotes[0][0] for _,quotes in bars],last_ts_10=[quotes[-1][0] for _,quotes in bars],
               entry_received=entry[2])
    prior=bars[0][1]
    previous='call' if prior[-1][1]>prior[0][1] else 'put' if prior[-1][1]<prior[0][1] else None
    return x,proof,previous,max(q[2] for _,qs in bars for q in qs),[(qs[0],qs[-1]) for _,qs in bars]


def _payload(db,folder,forecast,key,identity,artifact,artifact_sha,wall,check):
    if (not isinstance(forecast,dict) or type(forecast.get('id')) is not int or forecast['id']<=0
            or not isinstance(forecast.get('asset'),str) or not 1<=len(forecast['asset'])<=64
            or forecast.get('direction') not in ('call','put')
            or any(not _number(forecast.get(k)) for k in ('created','due','entry_ts','entry'))):
        raise _Skip('INVALID_FORECAST')
    created,due=forecast['created'],forecast['due']
    if (forecast['entry']<=0 or abs(due-created-60)>1e-6 or not 0<=created-forecast['entry_ts']<=5):
        raise _Skip('INVALID_FORECAST_HORIZON_OR_ENTRY')
    observed=wall()
    if not created<=observed<=created+5 or observed>=due:raise _Skip('LATE_OR_FUTURE_CAPTURE')
    model=artifact['model']
    if artifact['prospective_not_before']>created:raise _Skip('MODEL_NOT_YET_REGISTERED')
    row=db.execute('SELECT asset,model,model_version,created,due,entry_ts,entry,direction,status,runtime_run_id '
                   'FROM predictions WHERE id=?',(forecast['id'],)).fetchone()
    if not row or row[:8]!=(forecast['asset'],model_validation.MODEL,model_validation.MODEL_VERSION,
            created,due,forecast['entry_ts'],forecast['entry'],forecast['direction']):
        raise _Skip('SOURCE_FORECAST_MISMATCH')
    if row[8]!='PENDING':raise _Skip('SOURCE_ALREADY_HAS_OUTCOME')
    x,proof,previous,max_received,edges=_formation(db,forecast,check)
    payout,reason=learning_data._payout(db,forecast['asset'],created)
    if reason:raise _Skip(reason)
    probability=learning_model.predict(model,x)
    forward=shadow_forward.predict(artifact,forecast['asset'],x,created)
    candles=shadow_frames.capture(db,forecast['asset'],created,check,recent=edges)
    check()
    observed=wall()
    if not created<=observed<=created+5 or observed>=due:raise _Skip('LATE_OR_FUTURE_CAPTURE')
    random_direction='call' if int(digest([key,forecast['asset'],created,forecast['id'],'sha256_direction_v1'])[-2:],16)%2 else 'put'
    feature_names=list(learning_model.FEATURE_NAMES)
    threshold=model['config']['selection_threshold']
    payload=dict(schema_version=1,capture_version=VERSION,source_key=key,source_path=str(folder/'analysis.sqlite3'),
        source_identity=json.loads(identity),prediction_id=forecast['id'],asset=forecast['asset'],
        base_model=model_validation.MODEL,base_model_version=model_validation.MODEL_VERSION,runtime_run_id=row[9],
        created=created,due=due,entry_ts=forecast['entry_ts'],entry=forecast['entry'],entry_received=proof['entry_received'],
        direction=forecast['direction'],sma_direction=forecast['direction'],prior_direction=previous,
        random_direction=random_direction,random_baseline_version='sha256_direction_v1',
        model_id=model['candidate_id'],model_hash=model['model_hash'],artifact_sha256=artifact_sha,
        prospective_not_before=artifact['prospective_not_before'],probability=probability,payout=payout,
        selection_threshold=threshold,policy_min_payout=POLICY_MIN_PAYOUT,
        selected=bool(probability>=threshold and payout>=POLICY_MIN_PAYOUT),model_train_win_rate=model['train_win_rate'],
        x=x,feature_names=feature_names,features_proof=proof,
        feature_max_ts=max(proof['last_ts_10']),feature_max_received=max_received,
        feature_sha256=digest(dict(x=x,feature_names=feature_names,features_proof=proof)),
        regime='TREND' if x[4]>=.6 else 'RANGE' if x[4]<=.3 else 'MIXED',
        otc=forecast['asset'].lower().endswith('_otc'),recorded_at=observed)
    if candles:
        payload['candles']=candles
    if forward is not None:
        payload['forward']=forward
    return payload


def capture_batch(source_db,folder,forecasts,now,*,budget_seconds=.2,wall_clock=None,monotonic=None):
    """Capture only timely, complete rows. Source connection is never mutated.

    The optional passed source connection is used only to reject uncommitted
    callers. All feature queries use a separate query-only connection with a
    progress deadline. The asynchronous collector path passes None.
    """
    if not _number(budget_seconds) or not 0<budget_seconds<=MAX_CAPTURE_SECONDS:
        raise ValueError('Capture budget must be (0,2] seconds')
    if not _number(now) or now<0:raise ValueError('Finite formation time required')
    if not isinstance(forecasts,(list,tuple)):raise ValueError('A finite list of forecast descriptors is required')
    wall=wall_clock or time.time;clock=monotonic or time.monotonic
    started=clock();deadline=started+budget_seconds
    folder=Path(folder).resolve();path=folder/'analysis.sqlite3'
    items=list(forecasts)[:MAX_FORECASTS]
    status=dict(schema_version=1,capture_version=VERSION,mode='PAPER_ONLY',state='ready',at_utc=datetime.fromtimestamp(wall(),timezone.utc).isoformat(),
        requested=len(forecasts),captured=0,duplicates=0,skipped={},work_budget_seconds=budget_seconds,
        source_read_only=True,orders=0,timely_forecast_delivery=False)
    reasons=Counter();source=out=None
    if len(forecasts)>MAX_FORECASTS:reasons['FORECAST_BATCH_LIMIT']=len(forecasts)-MAX_FORECASTS
    def check():
        if clock()>=deadline:raise _Skip('CAPTURE_BUDGET_EXCEEDED')
    try:
        if source_db is not None and source_db.in_transaction:raise _Skip('SOURCE_NOT_COMMITTED')
        if not items:return status
        config_path=folder/'shadow/config.json'
        if not config_path.is_file():raise _Skip('VALIDATION_DISABLED')
        if config_path.stat().st_size>4096:raise _Skip('VALIDATION_CONFIG_INVALID')
        config=json.loads(config_path.read_text(encoding='utf-8'))
        if (not isinstance(config,dict) or type(config.get('schema_version')) is not int
                or config['schema_version']!=1 or type(config.get('enabled')) is not bool
                or config.get('mode')!='PAPER_ONLY'):
            raise _Skip('VALIDATION_CONFIG_INVALID')
        if not config['enabled']:
            status['state']='disabled'
            raise _Skip('VALIDATION_DISABLED')
        check()
        if not path.is_file():raise _Skip('SOURCE_NOT_AVAILABLE')
        key=source_key(path);stat=path.stat()
        identity=json.dumps(dict(device=stat.st_dev,inode=stat.st_ino),sort_keys=True)
        artifact,sha=_artifact(folder,key,identity,clock)
        check()
        source=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=0)
        source.execute('PRAGMA query_only=ON')
        source.set_progress_handler(lambda:int(clock()>=deadline),100)
        source.execute('BEGIN')
        # Validate registration without creating or changing any source schema.
        learning_data._protocol(source,now)
        target=folder/'shadow';target.mkdir(parents=True,exist_ok=True)
        out=sqlite3.connect(target/'live.sqlite3',timeout=0)
        out.execute('PRAGMA journal_mode=WAL')
        out.execute('PRAGMA synchronous=NORMAL')
        out.executescript(SCHEMA)
        # A fixed first-pair prefix must not consume every short capture budget.
        items=_fair_order(items,key,now)
        for index,forecast in enumerate(items):
            try:
                check()
                payload=_payload(source,folder,forecast,key,identity,artifact,sha,wall,check)
                text=canonical(payload);receipt_sha=hashlib.sha256(text.encode('utf-8')).hexdigest()
                check()
                cursor=out.execute('INSERT OR IGNORE INTO receipts(source_key,prediction_id,model_id,created,due,recorded_at,payload_json,receipt_sha256) VALUES (?,?,?,?,?,?,?,?)',
                    (key,payload['prediction_id'],payload['model_id'],payload['created'],payload['due'],payload['recorded_at'],text,receipt_sha))
                out.commit()
                if not cursor.rowcount:
                    status['duplicates']+=1
                    continue
                committed=wall()
                timely=bool(payload['recorded_at']<=committed<=payload['created']+5 and committed<payload['due'])
                reason='OK' if timely else 'COMMIT_AFTER_CAPTURE_WINDOW'
                out.execute('INSERT INTO receipt_commits VALUES (?,?,?,?)',(cursor.lastrowid,committed,int(timely),reason))
                out.commit()
                if timely:status['captured']+=1
                else:reasons[reason]+=1
            except _Skip as error:
                reasons[str(error)]+=1
                if str(error)=='CAPTURE_BUDGET_EXCEEDED':
                    reasons['CAPTURE_BUDGET_EXCEEDED']+=len(items)-index-1
                    break
    except (_Skip,sqlite3.Error,OSError,ValueError,TypeError,KeyError) as error:
        if isinstance(error,_Skip):reason=str(error)
        elif source is not None and clock()>=deadline:reason='CAPTURE_BUDGET_EXCEEDED'
        else:reason='SOURCE_NOT_COMMITTED' if source_db is not None and source_db.in_transaction else 'CAPTURE_DEPENDENCY_UNAVAILABLE'
        reasons[reason]+=max(0,len(forecasts)-status['captured']-status['duplicates']-sum(reasons.values()))
        status['state']=('disabled' if reason=='VALIDATION_DISABLED' else
            'partial' if reason=='CAPTURE_BUDGET_EXCEEDED' and status['captured']>0 else 'unavailable')
    finally:
        if source is not None:source.close()
        if out is not None:out.close()
        if status['state']=='ready' and reasons.get('CAPTURE_BUDGET_EXCEEDED'):
            status['state']='partial' if status['captured']>0 else 'unavailable'
        status.update(skipped=dict(reasons),elapsed_seconds=max(0,clock()-started))
        status['queue_drop_scope']='this_collector_process'
        target=folder/'shadow'
        # Status I/O is outside the collector thread. A broken report must never
        # affect source forecasts or the next capture job.
        try:
            if (target/'config.json').is_file():
                with _GUARD:status['queue_dropped_forecasts_total']=_QUEUE_DROPS[str(folder)]
                atomic_json(target/'capture_status.json',status)
        except (OSError,ValueError):pass
    return status


def _consume():
    while True:
        folder,forecasts,now=_QUEUE.get()
        try:
            capture_batch(None,folder,forecasts,now,budget_seconds=ASYNC_CAPTURE_SECONDS)
        except Exception:
            # The daemon owns no source writes and cannot stop quote ingestion.
            with _GUARD:_QUEUE_DROPS[str(folder)]+=len(forecasts)
        finally:_QUEUE.task_done()


def enqueue_capture(folder,forecasts,now):
    """Nonblocking quote-thread handoff; bounded queue, no SQLite or network."""
    global _THREAD
    folder=Path(folder).resolve()
    items=[dict(item) for item in forecasts[:MAX_FORECASTS]]
    if len(forecasts)>MAX_FORECASTS:
        with _GUARD:_QUEUE_DROPS[str(folder)]+=len(forecasts)-MAX_FORECASTS
    if not items:return False
    with _GUARD:
        if _THREAD is None or not _THREAD.is_alive():
            _THREAD=threading.Thread(target=_consume,name='shadow-live-capture',daemon=True)
            _THREAD.start()
    try:
        _QUEUE.put_nowait((folder,items,now))
        return True
    except queue.Full:
        with _GUARD:_QUEUE_DROPS[str(folder)]+=len(items)
        return False
