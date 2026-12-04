"""Read-only replay and prospectively registered validation of the frozen SMA.

A chronological split of old data is a post-hoc diagnostic, never a genuine
out-of-sample experiment. Eligibility requires results collected after explicit
registration, plus independent stream-only proof of formation and settlement.
"""
from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
import hashlib
import json
import math
import sqlite3


MODEL = 'sma3_10_frozen'
MODEL_VERSION = 'signaldesk_forward_v1'
# Scoring integrity version; this does not change the frozen strategy or its
# prospectively registered parameters. Legacy audit exports retain their hash.
REPLAY_RULE_VERSION = 'binary_stream_settlement_v2_causal_receipt'
MODEL_PARAMETERS = dict(model=MODEL,short=3,long=10,horizon=60,entry_max_age=5,
    settlement_window=5,stream_only=True,max_receive_lag=5,
    closed_bar_start_max_offset=10,closed_bar_end_min_offset=50,
    minimum_relative_separation=0.000001,holdout='prospectively_registered',wilson_z=1.959963984540054)
PARAMETERS_HASH = hashlib.sha256(json.dumps(MODEL_PARAMETERS,sort_keys=True,separators=(',',':')).encode()).hexdigest()

# These availability rules are already fixed in MODEL_PARAMETERS. Their verdict
# uses only quotes knowable at formation, never the later WIN/LOSS label. Warm-up
# and reconnect samples therefore stay outside the registered population, rather
# than poisoning an otherwise valid experiment for the whole history window.
FORMATION_QUALITY_EXCLUSIONS = frozenset((
    'ENTRY_NOT_KNOWN_STREAM','INCOMPLETE_STREAM_HISTORY','STALE_ENTRY'))


def number(value):
    return float(value) if type(value) in (int,float) and math.isfinite(value) else None


def wilson_lower(wins,n):
    if n<=0:
        return None
    z=1.959963984540054;p=wins/n
    return (p+z*z/(2*n)-z*math.sqrt(p*(1-p)/n+z*z/(4*n*n)))/(1+z*z/n)


def register_protocol(db,now,min_samples=100):
    """Explicit writer action; immutable once registered, no historical fitting."""
    if number(now) is None or now<0 or type(min_samples) is not int or min_samples<100:
        raise ValueError('A valid timestamp and at least 100 forward results are required')
    db.execute('''CREATE TABLE IF NOT EXISTS model_protocols(model TEXT NOT NULL,version TEXT NOT NULL,
        registered_at REAL NOT NULL,parameters_hash TEXT NOT NULL,validation_start REAL NOT NULL,
        min_samples INTEGER NOT NULL,PRIMARY KEY(model,version))''')
    row=db.execute('SELECT registered_at,parameters_hash,validation_start,min_samples FROM model_protocols WHERE model=? AND version=?',
                   (MODEL,MODEL_VERSION)).fetchone()
    if row:
        if row[1]!=PARAMETERS_HASH or row[3]<100 or row[3]!=min_samples:
            raise ValueError('Registered model protocol is immutable; use another version for any change')
        return dict(model=MODEL,version=MODEL_VERSION,registered_at=row[0],parameters_hash=row[1],validation_start=row[2],min_samples=row[3])
    db.execute('INSERT INTO model_protocols VALUES (?,?,?,?,?,?)',(MODEL,MODEL_VERSION,now,PARAMETERS_HASH,now,min_samples))
    return dict(model=MODEL,version=MODEL_VERSION,registered_at=now,parameters_hash=PARAMETERS_HASH,validation_start=now,min_samples=min_samples)


def columns(db,table):
    return {row[1] for row in db.execute('PRAGMA table_info('+table+')')}


def _price_label_evidence(item,quotes,times,by_ts,now):
    """Price-only label diagnostics, independent of SMA/history eligibility.

    These additive observations never change the legacy strict replay verdict.
    Conditional settlement uses the stored entry explicitly; it is not a claim
    that entry was independently known or that an order was executable.
    """
    created,due,entry_ts,price=(item[k] for k in ('created','due','entry_ts','entry'))
    entry=by_ts.get(entry_ts)
    entry_known=bool(entry and entry_ts<=entry[2]<=created)
    entry_match=bool(entry_known and math.isclose(entry[1],price,rel_tol=1e-10,abs_tol=1e-12))
    index=bisect_left(times,due)
    settlement=quotes[index] if index<len(quotes) and quotes[index][0]<=due+5 else None
    exit_known=bool(settlement and settlement[0]<=now and settlement[0]<=settlement[2]<=min(now,due+5))
    actual=None
    if exit_known and price>0 and item['direction'] in ('call','put'):
        delta=settlement[1]-price
        actual='TIE' if delta==0 else 'WIN' if (delta>0)==(item['direction']=='call') else 'LOSS'
    reason=None
    if due>now:reason='NOT_YET_DUE'
    elif abs(due-created-60)>1e-6:reason='INVALID_HORIZON'
    elif price<=0 or item['direction'] not in ('call','put'):reason='INVALID_PREDICTION'
    elif entry_ts>created:reason='ENTRY_TIMESTAMP_IN_FUTURE'
    elif created-entry_ts>5:reason='STALE_ENTRY'
    elif not entry_known:reason='ENTRY_NOT_KNOWN_STREAM'
    elif not entry_match:reason='STORED_ENTRY_MISMATCH'
    elif not exit_known:reason='SETTLEMENT_NOT_KNOWN_STREAM'
    elif item.get('outcome') not in ('WIN','LOSS','TIE'):reason='NO_STORED_DIRECTIONAL_OR_TIE_LABEL'
    elif item['outcome']!=actual:reason='STORED_OUTCOME_MISMATCH'
    else:reason='PRICE_VERIFIED_LABEL'
    price_verified=bool(entry_match and entry_ts<=created and created-entry_ts<=5 and exit_known
        and abs(due-created-60)<=1e-6 and due<=now and actual is not None)
    return dict(replay_rule_version=REPLAY_RULE_VERSION,
        label_independent_verified=reason=='PRICE_VERIFIED_LABEL',label_verification_reason=reason,
        price_verified_outcome=actual if price_verified else None,
        conditional_outcome_on_stored_entry=actual,
        label_agreement=(item.get('outcome')==actual) if actual is not None and item.get('outcome') in ('WIN','LOSS','TIE') else None,
        entry_stream_known_at_formation=entry_known,entry_stream_price_matches=entry_match,
        price_settlement_known_asof=exit_known,
        price_settlement_ts=settlement[0] if settlement else None,
        price_settlement_price=settlement[1] if settlement else None,
        price_settlement_received=settlement[2] if settlement else None,
        price_evidence_strength=('entry_and_exit_stream_known' if price_verified else
            'exit_stream_only_conditional_on_stored_entry' if actual is not None else 'no_timely_stream_exit'))


def replay_predictions(db,now,asset=None,window_seconds=7*86400,max_predictions=None,include_evidence=False):
    """Verify predictions without trusting their stored labels or history bars.

    Returns verified WIN/LOSS records and explicit exclusion counts. Quotes are
    loaded per asset, with bounded optional prediction selection for large audits.
    """
    if number(now) is None or number(window_seconds) is None or window_seconds<=0:
        raise ValueError('Valid replay time and window required')
    required={'asset','model','created','due','entry_ts','entry','direction','status','outcome'}
    if not required<=columns(db,'predictions') or not {'asset','ts','price','kind','received'}<=columns(db,'quotes'):
        return dict(records=[],rejections=[],excluded={'SOURCE_SCHEMA_UNSUPPORTED':1},examined=0,truncated=False,
                    replay_rule_version=REPLAY_RULE_VERSION)
    names=['asset','model','created','due','entry_ts','entry','direction','status','outcome']
    if 'exit' in columns(db,'predictions'):names.append('exit')
    if 'model_version' in columns(db,'predictions'):names.append('model_version')
    args=[now-window_seconds,now]
    where='created>=? AND created<=?'
    if asset is not None:
        where+=' AND asset=?';args.append(asset)
    total=db.execute('SELECT COUNT(*) FROM predictions WHERE '+where,args).fetchone()[0]
    sql='SELECT '+','.join(names)+' FROM predictions WHERE '+where+' ORDER BY created DESC,asset,model'
    if max_predictions is not None:
        if type(max_predictions) is not int or max_predictions<1:raise ValueError('Positive prediction bound required')
        sql+=' LIMIT ?';args.append(max_predictions)
    groups=defaultdict(list)
    for row in db.execute(sql,args):
        item=dict(zip(names,row));groups[item['asset']].append(item)
    verified=[];rejections=[];excluded=Counter()
    for symbol,items in groups.items():
        valid_times=[r for r in items if all(number(r[k]) is not None for k in ('created','due','entry_ts','entry'))]
        excluded['INVALID_NUMERIC']+=len(items)-len(valid_times)
        for item in items:
            if not all(number(item[k]) is not None for k in ('created','due','entry_ts','entry')):
                rejections.append(dict(item,reason='INVALID_NUMERIC'))
        if not valid_times:continue
        first=int(min(r['created'] for r in valid_times)//60)*60-600
        last=max(r['due'] for r in valid_times)+5
        history_by_minute=Counter();history_by_ts=Counter()
        if include_evidence:
            raw_quotes=db.execute("SELECT ts,price,received,kind FROM quotes WHERE asset=? AND ts BETWEEN ? AND ? ORDER BY ts",(symbol,first,last)).fetchall()
            quotes=[q[:3] for q in raw_quotes if q[3]=='stream']
            for q in raw_quotes:
                if q[3]!='stream' and number(q[0]) is not None:
                    history_by_ts[q[0]]+=1;history_by_minute[int(q[0]//60)*60]+=1
        else:
            quotes=db.execute("SELECT ts,price,received FROM quotes WHERE asset=? AND kind='stream' AND ts BETWEEN ? AND ? ORDER BY ts",(symbol,first,last)).fetchall()
        quotes=[tuple(q) for q in quotes if all(number(v) is not None for v in q) and q[1]>0]
        times=[q[0] for q in quotes];by_ts={q[0]:q for q in quotes}
        bars=defaultdict(list)
        for q in quotes:
            if 0<=q[2]-q[0]<=5:bars[int(q[0]//60)*60].append(q)
        for item in valid_times:
            created,due,entry_ts=item['created'],item['due'],item['entry_ts']
            reason=None;actual=None;exit_quote=None;missing_history_minute=None
            if item['model']!=MODEL:reason='UNSUPPORTED_MODEL'
            elif item['status']!='CLOSED':reason='NOT_CLOSED'
            elif abs(due-created-60)>1e-6 or due>now:reason='INVALID_HORIZON'
            elif item['direction'] not in ('call','put') or item['entry']<=0:reason='INVALID_PREDICTION'
            elif entry_ts>created:reason='ENTRY_TIMESTAMP_IN_FUTURE'
            elif created-entry_ts>5:reason='STALE_ENTRY'
            entry=by_ts.get(entry_ts)
            if not reason and (not entry or not entry_ts<=entry[2]<=created):
                reason='ENTRY_NOT_KNOWN_STREAM'
            elif not reason and not math.isclose(entry[1],item['entry'],rel_tol=1e-10,abs_tol=1e-12):
                reason='STORED_ENTRY_MISMATCH'
            closes=[]
            if not reason:
                minute=int(created//60)*60
                for offset in range(1,11):
                    stamp=minute-offset*60
                    known=[q for q in bars.get(stamp,()) if q[2]<=created]
                    if len(known)<2 or known[0][0]>stamp+10 or known[-1][0]<stamp+50:
                        reason='INCOMPLETE_STREAM_HISTORY';missing_history_minute=stamp;break
                    closes.append(known[-1][1])
            if not reason:
                short,long=sum(closes[:3])/3,sum(closes)/10
                expected='call' if short>long else 'put'
                if abs(short-long)/long<0.000001 or expected!=item['direction']:
                    reason='DIRECTION_REPLAY_MISMATCH'
            if not reason:
                index=bisect_left(times,due)
                exit_quote=quotes[index] if index<len(quotes) and quotes[index][0]<=due+5 else None
                if not exit_quote or exit_quote[0]>now or not exit_quote[0]<=exit_quote[2]<=min(now,due+5):
                    reason='SETTLEMENT_NOT_KNOWN_STREAM'
                else:
                    delta=exit_quote[1]-item['entry']
                    actual='TIE' if delta==0 else 'WIN' if (delta>0)==(item['direction']=='call') else 'LOSS'
                    if actual=='TIE':reason='TIE_EXCLUDED'
                    elif item['outcome']!=actual:reason='STORED_OUTCOME_MISMATCH'
                    elif 'exit' in item and (number(item['exit']) is None or not math.isclose(item['exit'],exit_quote[1],rel_tol=1e-10,abs_tol=1e-12)):
                        reason='STORED_EXIT_MISMATCH'
            evidence=None
            if include_evidence:
                minute=int(created//60)*60
                prior=[q for q in bars.get(minute-60,()) if q[2]<=created]
                complete=bool(len(prior)>=2 and prior[0][0]<=minute-50 and prior[-1][0]>=minute-10)
                prior_closes=list(closes);ten_complete=len(prior_closes)==10
                if not ten_complete:
                    prior_closes=[];ten_complete=True
                    for offset in range(1,11):
                        stamp=minute-offset*60
                        known=[q for q in bars.get(stamp,()) if q[2]<=created]
                        if len(known)<2 or known[0][0]>stamp+10 or known[-1][0]<stamp+50:
                            ten_complete=False;break
                        prior_closes.append(known[-1][1])
                movement=sum(abs(a-b) for a,b in zip(prior_closes,prior_closes[1:])) if ten_complete else None
                evidence=dict(stream_quote_count_in_loaded_range=len(quotes),
                    history_quote_at_entry_count=history_by_ts.get(entry_ts,0),
                    history_quotes_in_missing_minute=history_by_minute.get(missing_history_minute,0),
                    missing_history_minute=missing_history_minute,
                    entry_stream_present=entry is not None,
                    entry_stream_received=entry[2] if entry else None,
                    entry_stream_price=entry[1] if entry else None,
                    prior_bar_start=minute-60,prior_bar_complete=complete,
                    prior_bar_open=prior[0][1] if prior else None,
                    prior_bar_close=prior[-1][1] if prior else None,
                    prior_candle_direction=('call' if prior[-1][1]>prior[0][1] else 'put' if prior[-1][1]<prior[0][1] else None) if complete else None,
                    formation_closes_10=prior_closes if ten_complete else None,
                    regime_efficiency=abs(prior_closes[0]-prior_closes[-1])/movement if ten_complete and movement else None,
                    reconstructed_outcome=actual,
                    settlement_ts=exit_quote[0] if exit_quote else None,
                    settlement_price=exit_quote[1] if exit_quote else None,
                    settlement_received=exit_quote[2] if exit_quote else None)
                evidence.update(_price_label_evidence(item,quotes,times,by_ts,now))
            if reason:
                excluded[reason]+=1
                rejection=dict(item,reason=reason)
                if evidence is not None:rejection['evidence']=evidence
                rejections.append(rejection)
            else:
                record=dict(item,verified_outcome=actual,verified_exit=exit_quote[1],exit_ts=exit_quote[0])
                if evidence is not None:record['evidence']=evidence
                verified.append(record)
    return dict(replay_rule_version=REPLAY_RULE_VERSION,
        records=sorted(verified,key=lambda r:(r['created'],r['asset'])),rejections=rejections,
        excluded={k:v for k,v in sorted(excluded.items()) if v},examined=sum(map(len,groups.values())),truncated=total>sum(map(len,groups.values())),total_in_window=total)


def _summary(rows):
    n=len(rows);wins=sum(row['verified_outcome']=='WIN' for row in rows)
    return dict(n=n,wins=wins,win_rate=wins/n if n else None,wilson_lower=wilson_lower(wins,n))


def validate_model(db,asset,now,payout,min_samples=100,window_seconds=7*86400):
    if type(min_samples) is not int or min_samples<1:raise ValueError('Positive validation size required')
    replay=replay_predictions(db,now,asset,window_seconds)
    records=replay['records'];split=int(len(records)*0.6)
    details=dict(label='posthoc_diagnostic_not_genuine_oos',chronological_research=_summary(records[:split]),
                 chronological_holdout=_summary(records[split:]),verified_total=len(records),
                 excluded=replay['excluded'],examined=replay['examined'],truncated=replay['truncated'])
    reasons=[];protocol=None
    if {'model','version','registered_at','parameters_hash','validation_start','min_samples'}<=columns(db,'model_protocols'):
        row=db.execute('SELECT model,version,registered_at,parameters_hash,validation_start,min_samples FROM model_protocols WHERE model=? AND version=?',
                       (MODEL,MODEL_VERSION)).fetchone()
        if row:
            protocol=dict(zip(('model','version','registered_at','parameters_hash','validation_start','min_samples'),row))
            if (number(protocol['registered_at']) is None or number(protocol['validation_start']) is None or
                    not 0<=protocol['registered_at']<=protocol['validation_start']<=now):
                reasons.append('INVALID_OR_FUTURE_PROTOCOL');protocol=None
            elif protocol['parameters_hash']!=PARAMETERS_HASH or type(protocol['min_samples']) is not int or protocol['min_samples']<100:
                reasons.append('PROTOCOL_PARAMETERS_MISMATCH');protocol=None
    if protocol is None:
        reasons.append('LEGACY_UNREGISTERED_MODEL')
        assessed=records[split:]
    else:
        assessed=[row for row in records if row.get('model_version')==MODEL_VERSION and row['created']>=protocol['validation_start']]
        details.update(label='registered_forward_validation',protocol=protocol,pre_registration=_summary([r for r in records if r['created']<protocol['validation_start']]))
        registered_rejections=[r for r in replay['rejections'] if r.get('model_version')==MODEL_VERSION
            and r['model']==MODEL and (number(r['created']) is None or r['created']>=protocol['validation_start'])]
        integrity={'INVALID_NUMERIC','DIRECTION_REPLAY_MISMATCH','STORED_OUTCOME_MISMATCH','STORED_EXIT_MISMATCH',
            'STORED_ENTRY_MISMATCH','ENTRY_TIMESTAMP_IN_FUTURE','INVALID_HORIZON','INVALID_PREDICTION'}
        failures=Counter(r['reason'] for r in registered_rejections if r['reason'] in integrity)
        details['registered_integrity_failures']=dict(failures)
        details['registered_quality_exclusions']=dict(Counter(r['reason'] for r in registered_rejections
            if r['reason'] in FORMATION_QUALITY_EXCLUSIONS))
        details['quality_filter_basis']='preregistered_formation_availability_rules_before_outcomes'
        if failures:reasons.append('REPLAY_INTEGRITY_FAILURE')
    stats=_summary(assessed)
    rate=number(payout)
    if rate is None or not 0<rate<=100:
        rate=None;reasons.append('INVALID_PAYOUT')
    elif rate>1:rate/=100
    break_even=1/(1+rate) if rate is not None else None
    lower_return=(1+rate)*stats['wilson_lower']-1 if rate is not None and stats['wilson_lower'] is not None else None
    required=max(min_samples,protocol['min_samples'] if protocol else 100)
    if stats['n']<required:reasons.append('INSUFFICIENT_VERIFIED_FORWARD_RESULTS' if protocol else 'INSUFFICIENT_DIAGNOSTIC_HOLDOUT')
    if lower_return is not None and lower_return<=0:reasons.append('NO_POSITIVE_VALIDATED_EDGE')
    return dict(eligible=not reasons,reason_codes=list(dict.fromkeys(reasons)),asset=asset,model=MODEL,
        replay_rule_version=REPLAY_RULE_VERSION,
        model_version=MODEL_VERSION,payout=rate,break_even=break_even,lower_expected_return=lower_return,
        min_samples=required,split_details=details,**stats)
