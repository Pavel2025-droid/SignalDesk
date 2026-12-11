"""Audited decisions and positively acknowledged Telegram forecast receipts.

The receipt database contains no broker credentials. A delivery with a lost
response never authorizes a DEMO order. Source market databases are read only.
"""
from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
import sqlite3


RULE_VERSION = 'signaldesk_forward_v1'
MODEL = 'sma3_10_frozen'


def source_key(path):
    return hashlib.sha256(str(Path(path).resolve()).encode('utf-8')).hexdigest()


def _number(value):
    try:
        return type(value) in (int,float) and math.isfinite(value)
    except OverflowError:
        return False


def _positive_id(value):
    return type(value) is int and 0<value<=2**63-1


def _delivery_ids(encoded):
    try:
        ids=json.loads(encoded)
    except (TypeError,ValueError) as exc:
        raise ValueError('Delivery forecast IDs must be a JSON array of positive integers') from exc
    if not isinstance(ids,list) or any(not _positive_id(value) for value in ids):
        raise ValueError('Delivery forecast IDs must be a JSON array of positive integers')
    return ids


def decision_approved(decision, *, created, asset, direction, payout, at):
    """Validate the provenance and time bounds, not just a mutable boolean."""
    from .decision_quality import VERSION
    try:
        checked = decision['checked_at']
        quality,validation = decision['quality'],decision['validation']
        features,scenario = quality['features'],quality['scenario']
        return bool(decision['eligible'] is True and decision['rule_version']==RULE_VERSION
            and quality['eligible'] is True and validation['eligible'] is True
            and all(_number(v) for v in (created,checked,at,payout,validation['evaluated_at']))
            and 0<=created<=checked<=at and at-created<=5 and 0<=checked-validation['evaluated_at']<=60
            and features['version']==VERSION and features['source']=='stream_only'
            and features['decision_as_of']==created and features['freshness_as_of']==checked
            and scenario['requested_direction']==direction and scenario['expiry_ts']==created+60
            and scenario['valid_until']==created+5 and scenario.get('direction_changed') is False
            and validation['model']==MODEL and validation['model_version']==RULE_VERSION
            # Catalogues/receipts use percent (92); validation uses net rate (.92).
            and validation['asset']==asset and _number(validation['payout'])
            and abs(validation['payout']-payout/100)<=0.000000001
            and type(validation['n']) is int and validation['n']>=100
            and _number(validation['wilson_lower']) and _number(validation['break_even'])
            and 0<=validation['wilson_lower']<=1 and 0<payout<=100
            and abs(validation['break_even']-1/(1+payout/100))<=0.000000001
            and validation['wilson_lower']>validation['break_even']
            and _number(validation['lower_expected_return']) and validation['lower_expected_return']>0
            and abs(validation['lower_expected_return']-
                    ((1+payout/100)*validation['wilson_lower']-1))<=0.000000001)
    except (KeyError,TypeError,AttributeError):
        return False


def ensure_schema(db):
    db.executescript('''
        CREATE TABLE IF NOT EXISTS signal_decisions(
            source_key TEXT NOT NULL,prediction_id INTEGER NOT NULL,stage TEXT NOT NULL,
            checked_at REAL NOT NULL,eligible INTEGER NOT NULL,reason_codes TEXT NOT NULL,
            decision_json TEXT NOT NULL,PRIMARY KEY(source_key,prediction_id,stage));
        CREATE TABLE IF NOT EXISTS forecast_receipts(
            source_key TEXT NOT NULL,prediction_id INTEGER NOT NULL,
            asset TEXT NOT NULL,direction TEXT NOT NULL,model TEXT NOT NULL,model_version TEXT NOT NULL,
            created REAL NOT NULL,due REAL NOT NULL,entry_ts REAL NOT NULL,payout REAL NOT NULL,
            delivery_batch TEXT NOT NULL,telegram_message_id INTEGER NOT NULL,sent_at REAL NOT NULL,
            decision_json TEXT NOT NULL,PRIMARY KEY(source_key,prediction_id));
        CREATE INDEX IF NOT EXISTS receipt_time ON forecast_receipts(source_key,sent_at);
    ''')
    db.commit()


class DecisionGate:
    def __init__(self, state_db, *, assessor=None, validator=None):
        self.db = state_db
        ensure_schema(state_db)
        self.assessor = assessor
        self.validator = validator
        self.cache = {}

    def validate_asset(self, db, asset, now, payout, source=None):
        from .model_validation import validate_model
        signature = db.execute('''SELECT COUNT(*),COALESCE(MAX(id),0) FROM predictions
            WHERE asset=? AND status='CLOSED' AND created<=? AND due<=?''', (asset,now,now)).fetchone()
        key = (source,asset,payout,int(now//60),signature)
        if key not in self.cache or self.cache[key]['evaluated_at']>now:
            result = (self.validator or validate_model)(db,asset,now,payout)
            self.cache[key] = dict(result, evaluated_at=now)
            if len(self.cache)>500:
                self.cache = {key:self.cache[key]}
        return self.cache[key]

    def evaluate(self, db, path, signal, now, payout, *, stage='candidate'):
        from .decision_quality import assess_market
        reasons = []
        try:
            columns = {r[1] for r in db.execute('PRAGMA table_info(predictions)')}
            row = (db.execute('SELECT model,model_version,asset,direction,created,due,entry_ts,entry FROM predictions WHERE id=?',
                              (signal.id,)).fetchone() if 'model_version' in columns else None)
            if row is None or row[:2] != (MODEL,RULE_VERSION):
                reasons.append('LEGACY_UNREGISTERED_MODEL')
            elif row[2:] != (signal.asset,signal.direction,signal.created,signal.due,signal.entry_ts,signal.entry):
                reasons.append('PREDICTION_BINDING_MISMATCH')
            quality = (self.assessor or assess_market)(db,signal.asset,signal.direction,
                signal.created,signal.entry_ts,now=now)
            validation = self.validate_asset(db,signal.asset,now,payout,source_key(path))
            if not isinstance(quality,dict) or not isinstance(validation,dict):
                raise ValueError('Quality and validation decisions must be objects')
            # Invalid diagnostics must fail closed with a durable rejection,
            # including results that already say eligible=False.
            json.dumps([quality,validation],allow_nan=False)
            if quality.get('eligible') is not True:
                codes=quality.get('reason_codes')
                reasons.extend(codes if isinstance(codes,list) and codes and
                    all(isinstance(code,str) for code in codes) else ['QUALITY_REJECTED'])
            if validation.get('eligible') is not True:
                codes=validation.get('reason_codes')
                reasons.extend(codes if isinstance(codes,list) and codes and
                    all(isinstance(code,str) for code in codes) else ['MODEL_NOT_VALIDATED'])
        except (sqlite3.Error,ValueError,TypeError,KeyError,OverflowError,AttributeError):
            reasons.append('DECISION_DATA_UNAVAILABLE')
            quality = {'eligible':False,'reason_codes':['QUALITY_UNAVAILABLE']}
            validation = {'eligible':False,'reason_codes':['VALIDATION_UNAVAILABLE']}
        decision = dict(eligible=not reasons,reason_codes=sorted(set(reasons)),
                        quality=quality,validation=validation,checked_at=now,rule_version=RULE_VERSION)
        if decision['eligible'] and not decision_approved(decision,created=signal.created,
                asset=signal.asset,direction=signal.direction,payout=payout,at=now):
            decision.update(eligible=False,reason_codes=['DECISION_PROVENANCE_INVALID'])
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO signal_decisions VALUES (?,?,?,?,?,?,?)',
                (source_key(path),signal.id,stage,now,int(decision['eligible']),
                 json.dumps(decision['reason_codes']),json.dumps(decision,ensure_ascii=False,allow_nan=False)))
        return decision


def publish_receipts(state_db, source_db, path, signals, decisions, *, batch, message_id, sent_at, metrics):
    """Publish only forecasts covered by the same successful delivery record."""
    if (not _positive_id(message_id) or not isinstance(batch,str) or not 0<len(batch)<=200
            or not _number(sent_at) or sent_at<0):
        raise ValueError('A valid positive Telegram acknowledgment is required')
    key = source_key(path)
    delivery = state_db.execute('SELECT source,ids,status,message_id FROM deliveries WHERE batch=?', (batch,)).fetchone()
    if (not delivery or delivery[0]!=key or delivery[2]!='SENT'
            or not _positive_id(delivery[3]) or delivery[3]!=message_id):
        raise ValueError('A matching positive Telegram acknowledgment is required')
    ids = _delivery_ids(delivery[1])
    rows = []
    for signal in signals:
        decision = decisions.get(signal.id,{})
        payout = metrics[signal.asset]['current_payout']
        if (not _positive_id(signal.id) or signal.id not in ids or not decision_approved(decision,created=signal.created,
                asset=signal.asset,direction=signal.direction,payout=payout,at=sent_at)
                or not _number(sent_at) or not 0<=sent_at-signal.created<=5
                or not _number(payout) or not 0<=payout<=100):
            continue
        row = source_db.execute('''SELECT model,model_version,asset,direction,created,due,entry_ts,entry
            FROM predictions WHERE id=?''',(signal.id,)).fetchone()
        if row != (MODEL,RULE_VERSION,signal.asset,signal.direction,signal.created,signal.due,signal.entry_ts,signal.entry):
            continue
        rows.append((key,signal.id,signal.asset,signal.direction,MODEL,RULE_VERSION,
            signal.created,signal.due,signal.entry_ts,payout,batch,message_id,sent_at,
            json.dumps(decision,ensure_ascii=False,allow_nan=False)))
    with state_db:
        state_db.executemany('INSERT OR IGNORE INTO forecast_receipts VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',rows)
    return len(rows)


class ReceiptReader:
    def __init__(self, path):
        self.path = Path(path).resolve()

    def candidates(self, source_path, now, max_age=5):
        if not _number(now) or not _number(max_age) or not 0<max_age<=5:
            raise ValueError('A valid request time and age of at most five seconds are required')
        try:
            db = sqlite3.connect(self.path.as_uri()+'?mode=ro',uri=True,timeout=1)
        except sqlite3.Error:
            return []
        try:
            db.execute('PRAGMA query_only=ON')
            rows = db.execute('''SELECT r.*,d.ids FROM forecast_receipts r JOIN deliveries d
                ON d.batch=r.delivery_batch AND d.source=r.source_key AND d.status='SENT'
                AND d.message_id=r.telegram_message_id
                WHERE r.source_key=? AND r.sent_at BETWEEN ? AND ? AND r.created BETWEEN ? AND ?
                ORDER BY r.sent_at DESC,r.prediction_id''',
                (source_key(source_path),now-max_age,now,now-max_age,now)).fetchall()
            result = []
            fields = ('source_key','prediction_id','asset','direction','model','model_version',
                      'created','due','entry_ts','payout','delivery_batch','telegram_message_id','sent_at')
            for row in rows:
                item = dict(zip(fields,row[:13]))
                try:
                    item['decision'] = json.loads(row[13])
                    ids = _delivery_ids(row[14])
                    decision = item['decision']
                    if (not _positive_id(item['prediction_id']) or not _positive_id(item['telegram_message_id'])
                            or not isinstance(item['delivery_batch'],str) or not 0<len(item['delivery_batch'])<=200
                            or item['prediction_id'] not in ids or item['model']!=MODEL
                            or item['model_version']!=RULE_VERSION or item['direction'] not in ('call','put')
                            or any(not _number(item[k]) for k in ('created','due','entry_ts','payout','sent_at'))
                            or not item['created']<=item['sent_at']<=now
                            or abs(item['due']-item['created']-60)>0.000001
                            or not item['created']-5<=item['entry_ts']<=item['created']
                            or item['due']<=now or not 0<=item['payout']<=100
                            or not decision_approved(decision,created=item['created'],asset=item['asset'],
                                direction=item['direction'],payout=item['payout'],at=item['sent_at'])):
                        continue
                except (ValueError,TypeError,AttributeError,KeyError):
                    continue
                result.append(item)
            return result
        except sqlite3.Error:
            return []
        finally:
            db.close()

    def close(self):
        pass  # Connections are deliberately scoped to a single read snapshot.
