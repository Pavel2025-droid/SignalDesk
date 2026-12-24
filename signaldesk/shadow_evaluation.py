"""Evaluate sealed, locally recorded-before-outcome shadow forecasts.

No order, Telegram, fitting or source-write API is used here. Comparators share
the SAME captured SMA formation opportunities and payout, not random entry times.
Calibration is diagnostic and never fitted to these evaluation outcomes.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import time

from . import learning_data, learning_model, model_validation, shadow_forward, shadow_frames
from .atomic_status import atomic_json
from .instance import InstanceLock
from .atomic_files import atomic_write_text as _atomic_write

VERSION = 'sealed_live_shadow_evaluation_v1'
SETTLEMENT_GRACE = 2
WINDOWS = (('1h', 3600), ('6h', 21600), ('24h', 86400), ('7d', 604800))
MAX_MODELS = 30
MAX_GROUPS = 100
STOP = 'evaluation.stop.request'


def _number(value):
    return type(value) in (int, float) and math.isfinite(value)


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def _digest(value):
    return hashlib.sha256(_canonical(value).encode()).hexdigest()


def _same(a, b):
    return _number(a) and _number(b) and math.isclose(a, b, rel_tol=1e-12, abs_tol=1e-8)


class _Cancelled(RuntimeError):
    pass


class _Budget:
    def __init__(self, path, seconds):
        self.started = time.monotonic()
        self.deadline = self.started + seconds
        self.path = path
        self.reason = None
        self.next_stop_poll = self.started

    def cancelled(self, *, force=False):
        if self.reason is not None:
            return True
        # The SQLite handler runs every 1000 VM instructions. Limit only the
        # filesystem probe. The monotonic deadline is checked on every call.
        now = time.monotonic()
        if force or now >= self.next_stop_poll:
            self.next_stop_poll = now + .05
            if self.path.exists():
                self.reason = 'SHADOW_EVALUATION_STOP_REQUESTED'
                return True
            now = time.monotonic()
        if now >= self.deadline:
            self.reason = 'SHADOW_EVALUATION_BUDGET_EXCEEDED'
        return self.reason is not None

    def check(self):
        if self.cancelled(force=True):raise _Cancelled(self.reason)


def _schema(db):
    shadow_forward.schema(db)
    shadow_frames.schema(db)
    db.executescript('''
        CREATE TABLE IF NOT EXISTS evaluation_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS evaluation_records(
          receipt_id INTEGER PRIMARY KEY,receipt_hash TEXT NOT NULL,payload_json TEXT NOT NULL,
          created REAL,model_id TEXT,asset TEXT,status TEXT NOT NULL,reason TEXT NOT NULL,
          outcome_json TEXT,evaluated_at REAL NOT NULL);
        CREATE INDEX IF NOT EXISTS evaluation_status ON evaluation_records(status,receipt_id);
        CREATE TABLE IF NOT EXISTS outcomes(
          receipt_id INTEGER PRIMARY KEY,model_id TEXT NOT NULL,source_key TEXT NOT NULL,
          prediction_id INTEGER NOT NULL,asset TEXT NOT NULL,created REAL NOT NULL,due REAL NOT NULL,
          recorded_at REAL NOT NULL,payout REAL NOT NULL,probability REAL NOT NULL,selected INTEGER NOT NULL,
          y INTEGER,tie INTEGER NOT NULL,sma_return REAL NOT NULL,prior_return REAL NOT NULL,
          random_return REAL NOT NULL,prior_trades INTEGER NOT NULL,otc INTEGER NOT NULL,
          regime TEXT NOT NULL,utc_hour INTEGER NOT NULL,utc_day INTEGER NOT NULL,evidence_json TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS outcome_time ON outcomes(created,model_id);
        CREATE INDEX IF NOT EXISTS outcome_model_time ON outcomes(model_id,created);
        CREATE TRIGGER IF NOT EXISTS outcome_no_update BEFORE UPDATE ON outcomes
          BEGIN SELECT RAISE(ABORT,'shadow outcome is immutable'); END;
        CREATE TRIGGER IF NOT EXISTS outcome_no_delete BEFORE DELETE ON outcomes
          BEGIN SELECT RAISE(ABORT,'shadow outcome is immutable'); END;
    ''')


def _readonly(path, budget):
    db = sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=.5)
    db.execute('PRAGMA query_only=ON')
    db.set_progress_handler(lambda: int(budget.cancelled()), 1000)
    db.execute('BEGIN')
    return db


def _receipt(live, receipt_id):
    return live.execute('''SELECT r.id,r.source_key,r.prediction_id,r.model_id,r.created,r.due,
        r.recorded_at,r.payload_json,r.receipt_sha256,c.committed_at,c.valid,c.reason
        FROM receipts r LEFT JOIN receipt_commits c ON c.receipt_id=r.id WHERE r.id=?''', (receipt_id,)).fetchone()


def _validate_receipt(row, folder, now, budget):
    """Return immutable payload and one reject reason; pending seal is explicit."""
    try:
        payload = json.loads(row[7])
        if not isinstance(payload, dict) or _digest(payload) != row[8]:return None, 'RECEIPT_HASH_MISMATCH'
    except (ValueError, TypeError, OverflowError):return None, 'RECEIPT_PAYLOAD_INVALID'
    p = payload
    if p.get('schema_version') != 1 or type(p.get('schema_version')) is not int \
            or p.get('capture_version') != 'live_shadow_receipt_v1':return p, 'RECEIPT_VERSION_UNSUPPORTED'
    fields = ('created', 'due', 'entry_ts', 'entry', 'entry_received', 'recorded_at',
              'prospective_not_before', 'probability', 'payout', 'feature_max_ts', 'feature_max_received',
              'selection_threshold', 'policy_min_payout')
    if any(not _number(p.get(k)) for k in fields):return p, 'INVALID_RECEIPT_NUMERIC'
    if (p['created'] < 0 or abs(p['due'] - p['created'] - 60) > 1e-6 or p['entry'] <= 0
            or not p['entry_ts'] <= p['entry_received'] <= p['created']
            or not 0 <= p['created'] - p['entry_ts'] <= 5):return p, 'INVALID_FORMATION_TIME_OR_PRICE'
    if (not p['created'] <= p['recorded_at'] <= min(p['created'] + 5, now)
            or p['recorded_at'] >= p['due']):return p, 'NOT_RECORDED_BEFORE_OUTCOME'
    if row[10] is None:
        return p, 'PENDING_RECEIPT_SEAL' if now < p['created'] + 7 else 'RECEIPT_NOT_SEALED'
    if (row[10] != 1 or not _number(row[9]) or not p['recorded_at'] <= row[9] <= min(p['created'] + 5, now)
            or row[9] >= p['due']):return p, 'RECEIPT_COMMIT_NOT_TIMELY'
    if (p.get('source_key') != row[1] or p.get('prediction_id') != row[2] or p.get('model_id') != row[3]
            or not _same(p['created'], row[4]) or not _same(p['due'], row[5])
            or not _same(p['recorded_at'], row[6])):return p, 'RECEIPT_INDEX_MISMATCH'
    source = (folder / 'analysis.sqlite3').resolve()
    identity = source.stat()
    if (p.get('source_key') != _digest({'path': os.path.normcase(str(source))})
            or Path(p.get('source_path', '')).resolve() != source
            or p.get('source_identity') != dict(device=identity.st_dev, inode=identity.st_ino)):
        return p, 'SOURCE_IDENTITY_MISMATCH'
    if (type(p.get('prediction_id')) is not int or p['prediction_id'] <= 0
            or not isinstance(p.get('asset'), str) or re.fullmatch(r'[A-Za-z0-9_./#-]{1,64}', p['asset']) is None
            or p.get('base_model') != model_validation.MODEL
            or p.get('base_model_version') != model_validation.MODEL_VERSION):return p, 'SOURCE_FORECAST_IDENTITY_INVALID'
    if (p.get('direction') not in ('call', 'put') or p.get('sma_direction') != p['direction']
            or p.get('prior_direction') not in ('call', 'put', None)
            or p.get('random_direction') not in ('call', 'put')
            or p.get('random_baseline_version') != 'sha256_direction_v1'):
        return p, 'BASELINE_IDENTITY_INVALID'
    expected_random='call' if int(_digest([p['source_key'],p['asset'],p['created'],p['prediction_id'],
                                         'sha256_direction_v1'])[-2:],16)%2 else 'put'
    if p['random_direction']!=expected_random:return p, 'RANDOM_BASELINE_MISMATCH'
    if (not 0 <= p['probability'] <= 1 or not 0 < p['payout'] <= 100
            or p['policy_min_payout'] != 92 or type(p.get('selected')) is not bool
            or p['selected'] != (p['probability'] >= p['selection_threshold'] and p['payout'] >= 92)):
        return p, 'PROBABILITY_PAYOUT_OR_SELECTION_INVALID'
    if (type(p.get('otc')) is not bool or p['otc'] != p['asset'].lower().endswith('_otc')
            or p.get('regime') not in ('TREND', 'RANGE', 'MIXED')):return p, 'STRATUM_INVALID'
    if (p['prospective_not_before'] > p['created'] or p['feature_max_ts'] >= int(p['created']//60)*60
            or p['feature_max_received'] > p['created']):return p, 'MODEL_OR_FEATURE_NOT_AVAILABLE_AT_FORMATION'
    proof = p.get('features_proof')
    if not isinstance(proof, dict):return p, 'FEATURE_PROOF_INVALID'
    if p.get('feature_sha256') != _digest(dict(x=p.get('x'), feature_names=p.get('feature_names'), features_proof=proof)):
        return p, 'FEATURE_HASH_MISMATCH'
    closes = proof.get('formation_closes_10')
    starts, firsts, lasts = (proof.get(k) for k in ('bar_starts_10', 'first_ts_10', 'last_ts_10'))
    boundary = int(p['created']//60)*60
    if (not isinstance(closes, list) or not isinstance(starts, list) or not isinstance(firsts, list)
            or not isinstance(lasts, list) or any(len(v) != 10 for v in (closes, starts, firsts, lasts))
            or starts != [boundary - i*60 for i in range(1,11)]):return p, 'INCOMPLETE_FORMATION_PROOF'
    if any(not _number(v) for seq in (closes, firsts, lasts) for v in seq):return p, 'INVALID_FORMATION_PROOF'
    if any(not stamp <= first <= stamp+10 or not stamp+50 <= last < stamp+60
           for stamp, first, last in zip(starts, firsts, lasts)):return p, 'INCOMPLETE_FORMATION_PROOF'
    if (not _same(p['feature_max_ts'],max(lasts)) or p['feature_max_received']<max(lasts)
            or not _same(proof.get('entry_received'),p['entry_received'])):
        return p,'FEATURE_TIME_PROOF_MISMATCH'
    expected_x = learning_data._features(dict(direction=p['direction'], evidence=dict(formation_closes_10=closes)))
    if (expected_x is None or not isinstance(p.get('x'), list) or len(p['x']) != 6
            or any(not _same(a,b) for a,b in zip(expected_x,p['x']))
            or p.get('feature_names') != list(learning_model.FEATURE_NAMES)):
        return p, 'CAUSAL_FEATURE_MISMATCH'
    expected_regime='TREND' if expected_x[4]>=.6 else 'RANGE' if expected_x[4]<=.3 else 'MIXED'
    if p['regime']!=expected_regime:return p,'REGIME_FEATURE_MISMATCH'
    model_id = p['model_id']
    if not isinstance(model_id, str) or re.fullmatch(r'[A-Za-z0-9_-]{1,128}', model_id) is None:
        return p, 'MODEL_ID_INVALID'
    budget.check()
    artifact_path = folder/'learning/models'/(model_id+'.json')
    if artifact_path.stat().st_size > 2_000_000:return p, 'MODEL_ARTIFACT_TOO_LARGE'
    content = artifact_path.read_bytes()
    if hashlib.sha256(content).hexdigest() != p.get('artifact_sha256'):return p, 'MODEL_ARTIFACT_HASH_MISMATCH'
    artifact = json.loads(content)
    model = artifact.get('model', {})
    if (model.get('candidate_id') != model_id or model.get('model_hash') != p.get('model_hash')
            or model.get('source_key') != p['source_key']
            or not _same(artifact.get('prospective_not_before'), p['prospective_not_before'])
            or not _same(model.get('config',{}).get('selection_threshold'), p['selection_threshold'])
            or not _same(learning_model.predict(model,p['x']),p['probability'])):
        return p, 'MODEL_PROBABILITY_OR_REGISTRATION_MISMATCH'
    if 'forward' in p:
        expected = shadow_forward.predict(artifact,p['asset'],p['x'],p['created'])
        if expected is None or _canonical(expected)!=_canonical(p['forward']):
            return p,'FORWARD_PROOF_MISMATCH'
    budget.check()
    return p, None


def _formation_matches(source, p):
    row = source.execute('''SELECT asset,model,model_version,created,due,entry_ts,entry,direction
                           FROM predictions WHERE id=?''',(p['prediction_id'],)).fetchone()
    if row is None:return False
    if tuple(row[:3]) != (p['asset'],p['base_model'],p['base_model_version']) or row[7] != p['direction']:return False
    if any(not _same(a,b) for a,b in zip(row[3:7],(p['created'],p['due'],p['entry_ts'],p['entry']))):return False
    entry=source.execute('SELECT price,kind,received FROM quotes WHERE asset=? AND ts=?',
                         (p['asset'],p['entry_ts'])).fetchone()
    if not (entry and entry[1]=='stream' and _same(entry[0],p['entry'])
            and _same(entry[2],p['entry_received']) and p['entry_ts']<=entry[2]<=p['created']):return False
    proof=p['features_proof'];opening=None
    for index,(first,last,closing) in enumerate(zip(proof['first_ts_10'],proof['last_ts_10'],proof['formation_closes_10'])):
        for ts in (first,last):
            tick=source.execute('SELECT price,kind,received FROM quotes WHERE asset=? AND ts=?',(p['asset'],ts)).fetchone()
            if (not tick or tick[1]!='stream' or not _number(tick[0]) or tick[0]<=0
                    or not _number(tick[2]) or not ts<=tick[2]<=p['created'] or tick[2]-ts>5):return False
            if ts==last and not _same(tick[0],closing):return False
            if index==0 and ts==first:opening=tick[0]
    expected='call' if proof['formation_closes_10'][0]>opening else 'put' if proof['formation_closes_10'][0]<opening else None
    return p['prior_direction']==expected


def _return(direction, delta, payout):
    if direction is None:return 0.0
    if delta == 0:return 0.0
    return payout/100 if (delta>0)==(direction=='call') else -1.0


def _evaluate(source, p, now):
    if not _formation_matches(source,p):return None,'SOURCE_FORMATION_MISMATCH'
    payout,payout_reason=learning_data._payout(source,p['asset'],p['created'])
    if payout_reason or not _same(payout,p['payout']):return None,'SOURCE_PAYOUT_UNVERIFIABLE'
    # Close the entire receipt-lag window before resolving, so an earlier tick
    # arriving out of order cannot silently replace a favourable early result.
    if now < p['due'] + 5 + SETTLEMENT_GRACE:return None,'WAITING_FOR_SETTLEMENT_WINDOW'
    row=source.execute('''SELECT ts,price,received FROM quotes
        WHERE asset=? AND kind='stream' AND ts>=? AND ts<=? ORDER BY ts LIMIT 1''',
        (p['asset'],p['due'],p['due']+5)).fetchone()
    if row is None:return None,'SETTLEMENT_MISSING'
    ts,price,received=row
    if (not all(_number(v) for v in row) or price<=0 or not ts<=received<=min(now,p['due']+5)):
        return None,'INVALID_FIRST_SETTLEMENT'
    delta=price-p['entry']
    sma=_return(p['sma_direction'],delta,p['payout'])
    return dict(exit_ts=ts,exit_price=price,exit_received=received,
                sma_return=sma,prior_return=_return(p['prior_direction'],delta,p['payout']),
                random_return=_return(p['random_direction'],delta,p['payout']),
                y=None if delta==0 else int(sma>0),tie=int(delta==0)),None


def _store_result(db, source, live, receipt_id, folder, now, budget):
    budget.check()
    row=_receipt(live,receipt_id)
    if row is None:raise ValueError('SHADOW_RECEIPT_REMOVED')
    prior=db.execute('SELECT receipt_hash FROM evaluation_records WHERE receipt_id=?',(receipt_id,)).fetchone()
    if prior and prior[0]!=row[8]:raise ValueError('SHADOW_RECEIPT_MUTATED')
    try:
        p,reason=_validate_receipt(row,folder,now,budget)
        outcome=None
        if reason is None:outcome,reason=_evaluate(source,p,now)
    except (OSError,ValueError,TypeError,KeyError,OverflowError):
        p=None;outcome=None;reason='RECEIPT_OR_MODEL_EVIDENCE_UNAVAILABLE'
    pending=reason in ('PENDING_RECEIPT_SEAL','WAITING_FOR_SETTLEMENT_WINDOW')
    state='PENDING' if pending else 'RESOLVED' if outcome is not None else 'REJECTED'
    created=p.get('created') if isinstance(p,dict) and _number(p.get('created')) else None
    model=p.get('model_id') if isinstance(p,dict) and isinstance(p.get('model_id'),str) else None
    asset=p.get('asset') if isinstance(p,dict) and isinstance(p.get('asset'),str) else None
    db.execute('''INSERT INTO evaluation_records VALUES (?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(receipt_id) DO UPDATE SET status=excluded.status,reason=excluded.reason,
        outcome_json=excluded.outcome_json,evaluated_at=excluded.evaluated_at''',
        (receipt_id,row[8],row[7],created,model,asset,state,reason or 'VERIFIED_LIVE_RECEIPT',
         _canonical(outcome) if outcome else None,now))
    shadow_frames.observe(db,source,receipt_id,p,row[8],outcome,reason,budget.check)
    if outcome is not None:
        day=int(created//86400);hour=int(created//3600)%24
        evidence=dict(receipt_sha256=row[8],committed_at=row[9],**outcome)
        if 'forward' in p:
            shadow_forward.store(db,receipt_id,p,outcome)
            evidence['observations']=shadow_forward.diagnostic(p,outcome['y'])
        db.execute('INSERT OR IGNORE INTO outcomes VALUES ('+','.join('?' for _ in range(22))+')',
            (receipt_id,model,p['source_key'],p['prediction_id'],asset,created,p['due'],p['recorded_at'],
             p['payout'],p['probability'],int(p['selected']),outcome['y'],outcome['tie'],
             outcome['sma_return'],outcome['prior_return'],outcome['random_return'],
             int(p['prior_direction'] is not None),int(p['otc']),p['regime'],hour,day,_canonical(evidence)))
    return state


_SUMS='''COUNT(*),COALESCE(SUM(selected),0),COALESCE(SUM(tie),0),
 SUM(sma_return),SUM(prior_return),SUM(random_return),SUM(prior_trades),
 SUM(CASE WHEN selected=1 THEN sma_return ELSE 0 END),
 SUM(CASE WHEN selected=1 THEN prior_return ELSE 0 END),
 SUM(CASE WHEN selected=1 THEN random_return ELSE 0 END),
 SUM(CASE WHEN y IS NOT NULL THEN (probability-y)*(probability-y) END),
 SUM(CASE WHEN y IS NOT NULL THEN 1 ELSE 0 END),SUM(y),AVG(probability),
 SUM(CASE WHEN y IS NOT NULL THEN shadow_log_loss(probability,y) END)'''


def _summary(values):
    n,selected,ties,sma,prior,random,prior_trades,ss,sp,sr,brier,decisive,wins,probability,log_loss=values
    ev=lambda value,size:value/size if size else None
    return dict(n=n,selected_n=selected,ties=ties,decisive_n=decisive,sma_wins=wins or 0,
        prior_trades=prior_trades or 0,selection_coverage=selected/n if n else None,
        same_all_receipts=dict(sma_unit_ev=ev(sma,n),previous_candle_unit_ev=ev(prior,n),random_direction_unit_ev=ev(random,n)),
        same_model_selected_receipts=dict(n=selected,sma_unit_ev=ev(ss,selected),
            previous_candle_unit_ev=ev(sp,selected),random_direction_unit_ev=ev(sr,selected),
            paired_sma_minus_previous=ev(ss-sp,selected) if selected else None,
            paired_sma_minus_random=ev(ss-sr,selected) if selected else None),
        learned_policy_mean_return_per_observed_opportunity=ev(ss,n),
        brier=ev(brier,decisive),constant_half_brier=.25 if decisive else None,
        log_loss=ev(log_loss,decisive),constant_half_log_loss=math.log(2) if decisive else None,
        mean_predicted_probability=probability,account_profit=False,eligible_for_live=False)


def _aggregate(db,where,args,table,sums):
    return _summary(db.execute('SELECT '+sums+' FROM '+table+' WHERE '+where,args).fetchone())


def _calibration(db,where,args,table):
    rows=db.execute('''SELECT MIN(9,CAST(probability*10 AS INTEGER)),COUNT(*),AVG(probability),AVG(y),
        AVG((probability-y)*(probability-y)),SUM(y) FROM '''+table+''' WHERE y IS NOT NULL AND '''+where+
        ' GROUP BY 1 ORDER BY 1',args).fetchall()
    n=sum(r[1] for r in rows)
    result=[]
    for band,count,p,observed,brier,wins in rows:
        z=1.959963984540054;den=1+z*z/count
        mid=(observed+z*z/(2*count))/den
        margin=z*math.sqrt(observed*(1-observed)/count+z*z/(4*count*count))/den
        result.append(dict(bin=band,lower=band/10,upper=(band+1)/10,n=count,mean_prediction=p,
            observed_win_rate=observed,wins=wins,brier=brier,
            wilson_descriptive=[max(0,mid-margin),min(1,mid+margin)]))
    return dict(n=n,bins=result,ece=sum(r['n']*abs(r['mean_prediction']-r['observed_win_rate']) for r in result)/n if n else None,
        scope='diagnostic_only_no_fitting;ties_excluded;intervals_not_cluster_adjusted')


def build_metrics(db,now,check=lambda:None,*,compact=False):
    """Complete SQL totals; bounded displays explicitly identify omitted groups."""
    if not _number(now) or now<=0:raise ValueError('Positive finite metrics time required')
    def log_loss(probability,y):
        p=max(1e-12,min(1-1e-12,probability))
        return -y*math.log(p)-(1-y)*math.log(1-p)
    db.create_function('shadow_log_loss',2,log_loss,deterministic=True)
    if not compact:
        return _totals(db,now,check,'main.outcomes',_SUMS)
    # Private projection for this cycle only. Read the bulky records once, leave
    # their JSON proofs in the journal and compute the logarithm once per row.
    # No persistent index, cache or truncated sample. The existing progress
    # handler guards the projection, index creation and every aggregation.
    check()
    db.execute("""CREATE TEMP TABLE sd_week AS
        SELECT receipt_id,model_id,asset,created,payout,probability,selected,
               y,tie,sma_return,prior_return,random_return,prior_trades,
               otc,regime,utc_hour,utc_day,
               CASE WHEN y IS NOT NULL THEN shadow_log_loss(probability,y) END AS loss
          FROM main.outcomes WHERE created>=? AND created<=?""",(now-604800,now))
    try:
        db.execute('CREATE INDEX temp.sd_week_by_model ON sd_week(model_id,created)')
        db.execute('CREATE INDEX temp.sd_week_by_time ON sd_week(created)')
        return _totals(db,now,check,'temp.sd_week',_SUMS.replace('shadow_log_loss(probability,y)','loss'))
    finally:
        db.execute('DROP TABLE temp.sd_week')


def _totals(db,now,check,table,sums):
    result=dict(version=VERSION,as_of=now,account_profit=False,eligible_for_live=False,
        comparison_scope='same_captured_SMA_formation_opportunities_not_random_entry_times',
        source_scope='sealed_local_before_outcome_receipts_only',costs='recorded_payout;additional_fees_unknown',
        capture_coverage_scope='not_whole_source_universe;capture_skips_are_reported_separately',
        windows={},models=[],strata={},groups_display_cap=MAX_GROUPS,model_display_cap=MAX_MODELS,
        strata_are_descriptive_not_model_selection=True,independence_claim=False)
    coverage=dict(db.execute('SELECT status,COUNT(*) FROM evaluation_records GROUP BY status').fetchall())
    reasons=dict(db.execute("SELECT reason,COUNT(*) FROM evaluation_records WHERE status<'RESOLVED' OR status>'RESOLVED' GROUP BY reason").fetchall())
    result['coverage']=dict(total=sum(coverage.values()),scope='all_copied_receipts',status_counts=coverage,reasons=reasons,
                            resolved_fraction=coverage.get('RESOLVED',0)/sum(coverage.values()) if coverage else None)
    for name,seconds in WINDOWS:
        check();where='created>=? AND created<=?';args=(now-seconds,now)
        result['windows'][name]=dict(_aggregate(db,where,args,table,sums),calibration=_calibration(db,where,args,table))
    since=now-604800
    model_count=db.execute('SELECT COUNT(DISTINCT model_id) FROM '+table+' WHERE created>=? AND created<=?',(since,now)).fetchone()[0]
    # Pick a representative receipt inside the same window, during the
    # existing group scan. Never rescan the whole payload log per model.
    models=db.execute('SELECT model_id,MAX(created),MIN(receipt_id) FROM '+table+' WHERE created>=? AND created<=? '
                      'GROUP BY model_id ORDER BY MAX(created) DESC,model_id LIMIT ?',
                      (since,now,MAX_MODELS)).fetchall()
    for model,last,receipt_id in models:
        check();where='created>=? AND created<=? AND model_id=?';args=(since,now,model)
        days=db.execute('SELECT utc_day,COUNT(*),AVG(sma_return),SUM(selected),'
            'AVG(CASE WHEN selected=1 THEN sma_return END) FROM '+table+' WHERE '+where+' GROUP BY utc_day ORDER BY utc_day',args).fetchall()
        payload_row=db.execute('SELECT receipt_id,receipt_hash,payload_json FROM evaluation_records '
            "WHERE receipt_id=? AND model_id=? AND status='RESOLVED'",(receipt_id,model)).fetchone()
        provenance={}
        if payload_row:
            payload=json.loads(payload_row[2])
            provenance=dict(receipt_id=payload_row[0],receipt_sha256=payload_row[1],
                model_hash=payload.get('model_hash'),artifact_sha256=payload.get('artifact_sha256'),
                source_key=payload.get('source_key'),runtime_run_id=payload.get('runtime_run_id'),
                scope='one_receipt_example;all_receipts_preserved_in_evaluation_database')
        result['models'].append(dict(model_id=model,last_created=last,summary=_aggregate(db,where,args,table,sums),provenance=provenance,
            calibration=_calibration(db,where,args,table),utc_day_blocks=[dict(utc_day=d,n=n,sma_unit_ev=e,
                selected_n=s,selected_unit_ev=se) for d,n,e,s,se in days],
            confidence_interval=None,confidence_scope='insufficient_independent_block_protocol_for_profitability_claim'))
    result.update(total_models_7d=model_count,models_displayed=len(models),models_truncated=model_count>len(models))
    # The display order depends on support, never on a profitable result.
    for column in ('otc','asset','payout','utc_hour','regime'):
        check()
        count=db.execute('SELECT COUNT(DISTINCT '+column+') FROM '+table+' WHERE created>=? AND created<=?',(since,now)).fetchone()[0]
        rows=db.execute('SELECT '+column+',' +sums+' FROM '+table+' WHERE created>=? AND created<=? '
                        'GROUP BY '+column+' ORDER BY COUNT(*) DESC,'+column+' LIMIT ?',
                        (since,now,MAX_GROUPS)).fetchall()
        result['strata'][column]=dict(groups_total=count,groups_displayed=len(rows),truncated=count>len(rows),
            groups=[dict(group=row[0],**_summary(row[1:])) for row in rows])
    check()
    return result


def render_report(status,metrics):
    lines=['# Проверка живых экспериментальных прогнозов','',
        'Состояние: '+status['state']+'. Торговые заявки не отправляются.',
        'Сравниваются только заранее сохранённые и своевременно зафиксированные прогнозы.',
        'SMA, предыдущая свеча и случайное направление сравниваются в одинаковые моменты и при той же выплате.',
        'Это выборка моментов формирования SMA, а не случайные моменты всего рынка.','']
    coverage=metrics['coverage']
    lines+=['Записи: '+str(coverage['total'])+'; статусы: '+_canonical(coverage['status_counts'])+'.',
            'Неопределённые/отклонённые: '+_canonical(coverage['reasons'])+'.','',
            '| Окно | Исходы | Выбрано моделью | SMA, EV | Пред. свеча, EV | Случ. направление, EV | Brier |',
            '|---|---:|---:|---:|---:|---:|---:|']
    fmt=lambda x:'н/д' if x is None else f'{x:.5f}'
    for name,row in metrics['windows'].items():
        selected=row['same_model_selected_receipts']
        lines.append(f"| {name} | {row['n']} | {row['selected_n']} | {fmt(selected['sma_unit_ev'])} | "
                     f"{fmt(selected['previous_candle_unit_ev'])} | {fmt(selected['random_direction_unit_ev'])} | {fmt(row['brier'])} |")
    lines+=['','EV в таблице — условный результат единичной ставки на одной и той же отобранной выборке; '
             'это не баланс счёта. Предыдущая плоская свеча означает пропуск и нулевой результат на этой возможности.',
             'Ничьи дают 0 в доходности и исключаются из бинарной калибровки.',
             'Калибровка, временные окна, разрезы и ограничения отображения сохранены в metrics.json.',
             'Версии моделей показаны по свежести, разрезы — по размеру выборки. Лучшие группы автоматически не выбираются.',
             'Интервалы калибровочных корзин описательные; прибыльность и допуск новой модели ими не устанавливаются.']
    lines.extend(shadow_frames.lines(metrics.get('candles')))
    lines.extend(shadow_forward.lines(metrics.get('forward')))
    return '\n'.join(lines)+'\n'


def _configure_metrics_cache(db):
    # This worker closes its connection every cycle. Let the narrow projection
    # use a bounded page cache before spilling to disk. Leave main untouched.
    db.execute('PRAGMA temp.cache_size=-24576')


def _metrics_indexes(db, check):
    # This database is the evaluator's own state, never the quote source.
    # Avoid rereading large receipt payload pages just to count reject reasons.
    # The worker's SQL deadline also bounds initial index construction. A
    # cancelled build is atomic and retried on a later cycle, not published as
    # partial coverage. Keep it outside _schema's unguarded bootstrap work.
    check()
    db.execute('CREATE INDEX IF NOT EXISTS evaluation_reason_counts '
               'ON evaluation_records(status,reason)')
    check()


def run_cycle(folder,*,now=None,batch_size=256,budget_seconds=15):
    now=time.time() if now is None else now
    if not _number(now) or now<=0:raise ValueError('Positive finite now required')
    if type(batch_size) is not int or not 1<=batch_size<=1024:raise ValueError('batch_size must be 1..1024')
    if not _number(budget_seconds) or not 0<budget_seconds<=60:raise ValueError('budget must be in (0,60]')
    folder=Path(folder).resolve();state=folder/'shadow';state.mkdir(parents=True,exist_ok=True)
    status=dict(version=VERSION,mode='SEALED_LIVE_SHADOW_EVALUATION',state='starting',running=True,
        at_utc=datetime.fromtimestamp(now,timezone.utc).isoformat(),evaluated_at=now,
        orders=0,trading_enabled=False,promotion_allowed=False,source_read_only=True)
    lock=InstanceLock(state/'evaluation.cycle.lock')
    if not lock.acquire():return dict(status,state='busy',reason='EVALUATION_CYCLE_ALREADY_RUNNING')
    budget=_Budget(state/STOP,budget_seconds);db=source=live=None
    phase='open'
    try:
        budget.check()
        if not (folder/'analysis.sqlite3').is_file() or not (state/'live.sqlite3').is_file():
            status.update(state='waiting',reason='WAITING_FOR_LIVE_RECEIPTS')
            return status
        source=_readonly(folder/'analysis.sqlite3',budget);live=_readonly(state/'live.sqlite3',budget)
        db=sqlite3.connect(state/'evaluation.sqlite3',timeout=1);_schema(db)
        db.set_progress_handler(lambda:int(budget.cancelled()),1000)
        fingerprint=_digest({str(p.resolve()):dict(device=p.stat().st_dev,inode=p.stat().st_ino)
                             for p in (folder/'analysis.sqlite3',state/'live.sqlite3')})
        meta=dict(db.execute('SELECT key,value FROM evaluation_meta'))
        if meta.get('identity') not in (None,fingerprint):raise ValueError('EVALUATION_SOURCE_IDENTITY_CHANGED')
        cursor=int(meta.get('cursor','0'))
        if cursor:
            anchor=live.execute('SELECT receipt_sha256 FROM receipts WHERE id=?',(cursor,)).fetchone()
            if anchor is None or anchor[0]!=meta.get('anchor'):raise ValueError('EVALUATION_RECEIPT_ANCHOR_CHANGED')
        ids=[r[0] for r in db.execute("SELECT receipt_id FROM evaluation_records WHERE status='PENDING' ORDER BY receipt_id LIMIT ?",(batch_size,))]
        new=[r[0] for r in live.execute('SELECT id FROM receipts WHERE id>? ORDER BY id LIMIT ?',(cursor,batch_size))]
        phase='receipts'
        states=Counter()
        with db:
            for receipt_id in ids+new:
                states[_store_result(db,source,live,receipt_id,folder,now,budget)]+=1
            shadow_frames.settle(db,source,now,budget.check,batch_size*2)
            if new:
                cursor=new[-1]
                anchor=live.execute('SELECT receipt_sha256 FROM receipts WHERE id=?',(cursor,)).fetchone()[0]
            else:anchor=meta.get('anchor','')
            budget.check()
            db.executemany('INSERT OR REPLACE INTO evaluation_meta VALUES (?,?)',
                [('identity',fingerprint),('cursor',str(cursor)),('anchor',anchor),('version',VERSION)])
        budget.check()
        # Release read snapshots before computing the local summaries. Large
        # reports must not keep the collector's WAL pinned unnecessarily.
        source_total=live.execute('SELECT COUNT(*) FROM receipts').fetchone()[0]
        source.close();source=None
        live.close();live=None
        phase='metrics'
        status['before_metrics_seconds']=round(time.monotonic()-budget.started,3)
        _metrics_indexes(db,budget.check)
        _configure_metrics_cache(db)
        metrics=build_metrics(db,now,budget.check,compact=True)
        metrics['forward']=shadow_forward.summary(db,now)
        metrics['candles']=shadow_frames.summary(db,now)
        status.update(forward=metrics['forward'],candles=metrics['candles'],
                      comparison_source=hashlib.sha256(str((folder/'analysis.sqlite3').resolve()).encode()).hexdigest())
        phase='publish'
        metrics['coverage'].update(source_receipts_total=source_total,
            not_yet_scanned=max(0,source_total-metrics['coverage']['total']),
            source_resolved_fraction=metrics['coverage']['status_counts'].get('RESOLVED',0)/source_total if source_total else None)
        status.update(state='ready',processed=len(ids)+len(new),cycle_states=dict(states),cursor_id=cursor,
                      coverage=metrics['coverage'],models_7d=metrics['total_models_7d'])
        # Publish only a complete bounded metrics pass. A timeout preserves the
        # previous report even though independently committed outcomes remain.
        budget.check();atomic_json(state/'metrics.json',metrics)
        _atomic_write(state/'report.md',render_report(status,metrics))
    except (_Cancelled,sqlite3.Error,OSError,ValueError,TypeError,KeyError,OverflowError) as error:
        if db is not None:
            db.set_progress_handler(None,0);db.rollback()
        status.update(state='stopped' if budget.reason=='SHADOW_EVALUATION_STOP_REQUESTED' else 'unavailable',
                      interrupted_phase=phase,
                      reason=budget.reason or 'SHADOW_EVALUATION_UNAVAILABLE',error_type=type(error).__name__)
    finally:
        for connection in (db,source,live):
            if connection is not None:connection.close()
        status['elapsed_seconds']=max(0,time.monotonic()-budget.started)
        status['running']=status['state']!='stopped'
        try:atomic_json(state/'evaluation_status.json',status)
        finally:lock.close()
    return status


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--folder',type=Path,required=True)
    parser.add_argument('--deadline',type=float)
    parser.add_argument('--batch-size',type=int,default=256)
    parser.add_argument('--budget-seconds',type=float,default=15)
    parser.add_argument('--once',action='store_true')
    args=parser.parse_args(argv);now=time.time()
    deadline=now+43200 if args.deadline is None else args.deadline
    if not _number(deadline) or not now<deadline<=now+43200:parser.error('Deadline must be within twelve hours')
    if not 1<=args.batch_size<=1024:parser.error('Batch size must be 1..1024')
    if not _number(args.budget_seconds) or not 0<args.budget_seconds<=60:parser.error('Budget must be (0,60]')
    state=args.folder.resolve()/'shadow';state.mkdir(parents=True,exist_ok=True)
    lock=InstanceLock(state/'evaluation.worker.lock')
    if not lock.acquire():return 3
    end=time.monotonic()+deadline-now
    try:
        while not (state/STOP).exists() and time.monotonic()<end:
            result=run_cycle(args.folder,batch_size=args.batch_size,budget_seconds=args.budget_seconds)
            if args.once:return 0 if result['state']!='unavailable' else 1
            pause=min(end,time.monotonic()+10)
            while not (state/STOP).exists() and time.monotonic()<pause:time.sleep(max(0,min(.2,pause-time.monotonic())))
        return 0
    finally:lock.close()


if __name__=='__main__':raise SystemExit(main())
