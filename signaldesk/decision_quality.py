"""Deterministic quality/context assessment from observed stream ticks only.

This module issues no orders, changes no strategy direction and writes no data.
Heuristic context labels are not calibrated probabilities or profitable rules.
"""
from __future__ import annotations

import math
import sqlite3
import statistics
import time

from .signal_selection import is_currency_pair


VERSION = 'decision_quality_v1'
THRESHOLDS = {
    'stream_max_age_seconds':5,
    'stream_max_receipt_lag_seconds':5,
    'closed_minutes_required':10,
    'context_minutes':30,
    'minute_first_tick_at_most_second':10,
    'minute_last_tick_at_least_second':50,
    'minimum_ticks_per_minute':2,
    'relative_impulse_minimum_prior_minutes':20,
    'relative_impulse_ratio':3.0,
    'atr_period':14,
    'trend_relative_tolerance':0.000001,
    'regime_trend_efficiency_at_least':0.6,
    'regime_range_efficiency_at_most':0.3,
}


def _number(value):
    return float(value) if type(value) in (int,float) and math.isfinite(value) else None


def _trend(first,last):
    if first<=0:
        return 'UNKNOWN'
    relative = (last-first)/first
    if abs(relative)<THRESHOLDS['trend_relative_tolerance']:
        return 'FLAT'
    return 'UP' if relative>0 else 'DOWN'


QUALITY_QUERY = '''
WITH raw AS MATERIALIZED (
    SELECT ts,price,kind,received FROM quotes
    WHERE asset=:asset AND ts>=:start AND ts<=:now ORDER BY ts LIMIT 20001
), valid AS MATERIALIZED (
    SELECT ts,price,received,CAST(ts/60 AS INTEGER)*60 AS minute FROM raw
    WHERE kind='stream' AND typeof(ts) IN ('real','integer')
        AND typeof(price) IN ('real','integer') AND typeof(received) IN ('real','integer')
        AND ABS(ts)<1.7976931348623157e308 AND ABS(price)<1.7976931348623157e308
        AND ABS(received)<1.7976931348623157e308
        AND price>0 AND received>=ts AND received<=:now AND received-ts<=5
), closed AS MATERIALIZED (
    SELECT * FROM valid WHERE ts<:boundary AND received<=:created
), grouped AS (
    SELECT minute,MIN(ts) AS first_ts,MAX(ts) AS last_ts,
        MIN(price) AS low,MAX(price) AS high,COUNT(*) AS n FROM closed GROUP BY minute
)
SELECT 'bar',g.minute,o.price,g.high,g.low,c.price,g.first_ts,g.last_ts,g.n
    FROM grouped g JOIN closed o ON o.ts=g.first_ts JOIN closed c ON c.ts=g.last_ts
UNION ALL
SELECT 'current',ts,price,received,NULL,NULL,NULL,NULL,NULL FROM valid
    WHERE ts=(SELECT MAX(ts) FROM valid)
UNION ALL
SELECT 'entry',ts,price,received,NULL,NULL,NULL,NULL,NULL FROM valid
    WHERE ts=:entry AND received<=:created
UNION ALL
SELECT 'stats',(SELECT COUNT(*) FROM raw),
    (SELECT COUNT(*) FROM raw WHERE kind!='stream' OR kind IS NULL),
    (SELECT COUNT(*) FROM raw WHERE kind='stream')-(SELECT COUNT(*) FROM valid),
    (SELECT COUNT(*) FROM valid WHERE ts<:boundary AND received>:created),
    NULL,NULL,NULL,NULL
'''


def _aggregate(bars,created,seconds):
    """Two consecutive complete UTC bins, never a currently forming bin."""
    boundary = int(created//seconds)*seconds
    result = []
    for start in (boundary-2*seconds,boundary-seconds):
        children = [bars.get(minute) for minute in range(start,start+seconds,60)]
        if any(bar is None or not bar['complete'] for bar in children):
            return {'state':'UNKNOWN','available':False,'reason':'INCOMPLETE_CLOSED_BINS','bars':result}
        result.append(dict(start_ts=start,end_ts=start+seconds,o=children[0]['o'],
                           h=max(bar['h'] for bar in children),l=min(bar['l'] for bar in children),
                           c=children[-1]['c'],m1_minutes=len(children)))
    return {'state':_trend(result[0]['c'],result[1]['c']),'available':True,
            'method':'two_consecutive_closed_bin_closes','bars':result}


def _features(bars,created):
    boundary = int(created//60)*60
    prior = [bars.get(boundary-index*60) for index in range(1,31)]
    last = prior[0] if prior else None
    consecutive = []
    for bar in prior:
        if bar is None or not bar['complete']:
            break
        consecutive.append(bar)
    ten = consecutive[:10]
    m1 = {'state':'UNKNOWN','available':False,'reason':'INSUFFICIENT_COMPLETE_MINUTES'}
    if len(ten)==10:
        closes = [bar['c'] for bar in ten]
        sma3,sma10 = statistics.fmean(closes[:3]),statistics.fmean(closes)
        m1 = {'state':_trend(sma10,sma3),'available':True,
              'method':'sma3_vs_sma10_closed_stream','sma3':sma3,'sma10':sma10}
    baseline = prior[1:21]
    valid_baseline = (last is not None and last['complete'] and len(baseline)==20
                      and all(bar is not None and bar['complete'] for bar in baseline))
    median_body = statistics.median(bar['body'] for bar in baseline) if valid_baseline else None
    median_range = statistics.median(bar['range'] for bar in baseline) if valid_baseline else None
    body_ratio = last['body']/median_body if median_body and median_body>0 else None
    range_ratio = last['range']/median_range if median_range and median_range>0 else None
    ratios = [value for value in (body_ratio,range_ratio) if value is not None and math.isfinite(value)]
    atr = None
    if len(consecutive)>=15:
        atr = statistics.fmean(max(consecutive[i]['range'],
                                   abs(consecutive[i]['h']-consecutive[i+1]['c']),
                                   abs(consecutive[i]['l']-consecutive[i+1]['c'])) for i in range(14))
    efficiency = None
    regime = 'UNKNOWN'
    if len(ten)==10:
        closes = [bar['c'] for bar in reversed(ten)]
        travel = math.fsum(abs(b-a) for a,b in zip(closes,closes[1:]))
        efficiency = abs(closes[-1]-closes[0])/travel if travel else 0.0
        if efficiency>=THRESHOLDS['regime_trend_efficiency_at_least']:
            regime = 'TREND'
        elif efficiency<=THRESHOLDS['regime_range_efficiency_at_most']:
            regime = 'RANGE'
    return {'last_closed_minute':boundary-60,'closed_candle':last,
            'consecutive_complete_m1':len(consecutive),
            'complete_m1_in_window':sum(bar is not None and bar['complete'] for bar in prior),
            'missing_m1_minutes':[boundary-index*60 for index,bar in enumerate(prior,1) if bar is None],
            'incomplete_m1_minutes':[bar['minute'] for bar in prior if bar is not None and not bar['complete']],
            'median_prior20_body':median_body,'median_prior20_range':median_range,
            'relative_baseline_available':bool(valid_baseline),
            'body_ratio':body_ratio if body_ratio is not None and math.isfinite(body_ratio) else None,
            'range_ratio':range_ratio if range_ratio is not None and math.isfinite(range_ratio) else None,
            'relative_impulse':bool(valid_baseline and ratios and max(ratios)>=THRESHOLDS['relative_impulse_ratio']),
            'atr14_price':atr,'regime':regime,'regime_method':'10_closed_close_path_efficiency',
            'regime_efficiency':efficiency,
            'trends':{'M1':m1,'M5':_aggregate(bars,created,300),'M15':_aggregate(bars,created,900)}}


def _scenario(features,direction,created,current):
    last = features.get('closed_candle')
    m1 = features.get('trends',{}).get('M1',{}).get('state','UNKNOWN')
    wanted = 'UP' if direction=='call' else 'DOWN' if direction=='put' else 'UNKNOWN'
    setup = ('continuation' if m1==wanted and features.get('regime')=='TREND' else
             'rebound' if last and features.get('relative_impulse') and last['direction'] not in (wanted,'FLAT')
             else 'context')
    confirmation = invalidation = None
    if last and last['complete'] and wanted!='UNKNOWN':
        confirmation = {'price':last['h'] if wanted=='UP' else last['l'],
                        'condition':'above' if wanted=='UP' else 'below'}
        invalidation = {'price':last['l'] if wanted=='UP' else last['h'],
                        'condition':'below' if wanted=='UP' else 'above'}
    def crossed(level):
        if not current or level is None:
            return None
        return current['price']>level['price'] if level['condition']=='above' else current['price']<level['price']
    return {'setup':setup,'requested_direction':direction,'direction_changed':False,
            'confirmation':confirmation,'invalidation':invalidation,
            'confirmation_observed':crossed(confirmation),'invalidation_observed':crossed(invalidation),
            'valid_until':created+5 if created is not None else None,
            'expiry_seconds':60,'expiry_ts':created+60 if created is not None else None,
            'interpretation':'heuristic_context_only','probability':None}


def assess_market(db,asset,direction,created,entry_ts,now=None):
    """Assess source quality and optional context for an existing SMA direction.

    The ten most recent closed M1 bars must be fully observed in timely stream
    quotes. Longer context is optional and explicitly UNKNOWN when incomplete.
    Closed features use receipts known by ``created``; final entry/stream
    freshness is checked again at ``now``. No stored OHLC/history is trusted.
    """
    created,entry_ts = _number(created),_number(entry_ts)
    now = time.time() if now is None else _number(now)
    reasons = []
    def add(reason):
        if reason not in reasons:reasons.append(reason)
    if not is_currency_pair(asset):add('INVALID_ASSET')
    if direction not in ('call','put'):add('INVALID_DIRECTION')
    if created is None or entry_ts is None or now is None or min(created,entry_ts,now)<0:
        add('INVALID_TIME')
    elif now<created or entry_ts>created:
        add('FUTURE_DECISION_OR_ENTRY')
    elif now-created>5:
        add('EXPIRED_DECISION')
    features = {'version':VERSION,'thresholds':dict(THRESHOLDS),'source':'stream_only',
                'decision_as_of':created,'freshness_as_of':now}
    if reasons:
        return dict(eligible=False,reason_codes=reasons,features=features,
                    scenario=_scenario(features,direction,created,None))
    boundary = int(created//60)*60
    try:
        rows = db.execute(QUALITY_QUERY,{'asset':asset,'start':float(boundary-30*60),
            'boundary':float(boundary),'now':now,'created':created,'entry':entry_ts}).fetchall()
    except sqlite3.Error:
        add('MISSING_QUOTES_SCHEMA')
        return dict(eligible=False,reason_codes=reasons,features=features,
                    scenario=_scenario(features,direction,created,None))
    stats = next(row for row in rows if row[0]=='stats')
    if stats[1]>20000:
        add('QUOTE_WINDOW_TOO_DENSE')
        return dict(eligible=False,reason_codes=reasons,features=features,
                    scenario=_scenario(features,direction,created,None))
    bars,current,entry = {},None,None
    for row in rows:
        kind = row[0]
        if kind in ('current','entry'):
            point = {'ts':row[1],'price':row[2],'received':row[3]}
            if kind=='current':current=point
            else:entry=point
        elif kind=='bar':
            _,minute,opening,high,low,closing,first,last,count = row
            complete = (count>=THRESHOLDS['minimum_ticks_per_minute']
                and first<=minute+THRESHOLDS['minute_first_tick_at_most_second']
                and last>=minute+THRESHOLDS['minute_last_tick_at_least_second'])
            bars[minute] = dict(minute=minute,o=opening,h=high,l=low,c=closing,
                body=abs(closing-opening),range=high-low,
                direction='UP' if closing>opening else 'DOWN' if closing<opening else 'FLAT',
                first_ts=first,last_ts=last,n=count,complete=complete)
    features.update(_features(bars,created))
    features.update(current_stream=current,entry_stream=entry,
                    ignored_non_stream_rows=stats[2],ignored_invalid_rows=stats[3],
                    closed_rows_received_after_decision=stats[4])
    if entry is None:
        add('ENTRY_STREAM_NOT_KNOWN')
    elif now-entry['ts']>5 or now-entry['received']>5:
        add('STALE_ENTRY')
    if current is None or now-current['ts']>5 or now-current['received']>5:
        add('STALE_STREAM')
    required = [boundary-index*60 for index in range(1,11)]
    if not bars:
        add('NO_CLOSED_STREAM_HISTORY')
    if any(minute not in bars for minute in required):
        add('M1_GAP')
    if any(minute in bars and not bars[minute]['complete'] for minute in required):
        add('INCOMPLETE_M1')
    return dict(eligible=not reasons,reason_codes=reasons,features=features,
                scenario=_scenario(features,direction,created,current))
