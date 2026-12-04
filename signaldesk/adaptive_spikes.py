"""Stream-only absolute/relative impulse observations with bounded baselines.

The comparison describes observed candles. It predicts neither a reversal nor
its probability and does not change the strategy's direction.
"""
from __future__ import annotations

from collections import OrderedDict
from decimal import Decimal, InvalidOperation
import math
import sqlite3
import statistics

from .price_spikes import MARKERS
from .signal_selection import is_currency_pair


VERSION = 'adaptive_stream_spikes_v1'
ABSOLUTE_THRESHOLD = Decimal('0.200')
RELATIVE_THRESHOLD = Decimal('3')
BASELINE_MINUTES = 20
BASELINE_TTL = 30
INCOMPLETE_TTL = 2
MAX_CACHE_ENTRIES = 400
MINIMUM_BASELINE = Decimal('0.000000000001')
MAX_TICKS_PER_MINUTE = 10000


BASELINE_QUERY = '''
WITH valid AS MATERIALIZED (
    SELECT ts,price,CAST(ts/60 AS INTEGER)*60 AS minute FROM quotes
    WHERE asset=:asset AND kind='stream' AND ts>=:start AND ts<:end
        AND ts<=:now AND received<=:now AND received>=ts AND received-ts<=5
        AND typeof(ts) IN ('real','integer') AND typeof(price) IN ('real','integer')
        AND typeof(received) IN ('real','integer') AND price>0
        AND ABS(ts)<1.7976931348623157e308 AND ABS(price)<1.7976931348623157e308
        AND ABS(received)<1.7976931348623157e308
), grouped AS (
    SELECT minute,MIN(ts) AS first_ts,MAX(ts) AS last_ts,
        MIN(price) AS low,MAX(price) AS high,COUNT(*) AS n FROM valid GROUP BY minute
)
SELECT g.minute,o.price,g.high,g.low,c.price,g.first_ts,g.last_ts,g.n
    FROM grouped g JOIN valid o ON o.ts=g.first_ts JOIN valid c ON c.ts=g.last_ts
    ORDER BY g.minute
'''


def _number(value):
    return float(value) if type(value) in (int,float) and math.isfinite(value) else None


def _decimal(value):
    if type(value) not in (int,float):
        return None
    try:
        result = Decimal(str(value))
    except (InvalidOperation,ValueError):
        return None
    return result if result.is_finite() else None


def _ratio(numerator,denominator,epsilon):
    if denominator is None or denominator<=epsilon:
        return None
    result = numerator/denominator
    converted = float(result)
    return converted if math.isfinite(converted) else None


class AdaptiveSpikeDetector:
    """Keep closed comparison baselines; refresh the forming stream each call."""

    def __init__(self):
        self.cache = OrderedDict()
        self._last_now = None

    def _baseline(self,db,asset,target,now,source):
        key = (source,asset,target,VERSION)
        cached = self.cache.get(key)
        if cached:
            ttl = BASELINE_TTL if cached['complete'] else INCOMPLETE_TTL
            if 0<=now-cached['as_of']<ttl:
                self.cache.move_to_end(key)
                return cached
            self.cache.pop(key,None)
        rows = db.execute(BASELINE_QUERY,dict(asset=asset,start=target-BASELINE_MINUTES*60,
                                              end=target,now=now)).fetchall()
        bodies,ranges,reference,minutes = [],[],[],[]
        for minute,opening,high,low,closing,first,last,count in rows:
            values = [_decimal(v) for v in (opening,high,low,closing)]
            if any(value is None or value<=0 for value in values):
                continue
            opened,high,low,closed = values
            if (not low<=opened<=high or not low<=closed<=high
                    or count<2 or count>MAX_TICKS_PER_MINUTE
                    or not minute<=first<=minute+10 or not minute+50<=last<minute+60):
                continue
            bodies.append(abs(closed-opened));ranges.append(high-low)
            reference.append(opened);minutes.append(minute)
        expected = list(range(target-BASELINE_MINUTES*60,target,60))
        complete = minutes==expected
        result = dict(complete=complete,n=len(minutes),as_of=now,
                      median_body=statistics.median(bodies) if complete else None,
                      median_range=statistics.median(ranges) if complete else None,
                      epsilon=max(MINIMUM_BASELINE,statistics.median(reference)*MINIMUM_BASELINE)
                              if complete else MINIMUM_BASELINE)
        self.cache[key] = result
        self.cache.move_to_end(key)
        while len(self.cache)>MAX_CACHE_ENTRIES:
            self.cache.popitem(last=False)
        return result

    def _bar(self,db,asset,minute,now):
        rows = db.execute('''SELECT ts,price,received FROM quotes
            WHERE asset=? AND kind='stream' AND ts>=? AND ts<? AND ts<=?
                AND received<=? AND received>=ts AND received-ts<=5
            ORDER BY ts LIMIT ?''',
            (asset,minute,minute+60,now,now,MAX_TICKS_PER_MINUTE+1)).fetchall()
        if len(rows)>MAX_TICKS_PER_MINUTE:
            return None
        valid = []
        for ts,price,received in rows:
            ts_value,received_value,price_value = _number(ts),_number(received),_decimal(price)
            if (ts_value is None or received_value is None or price_value is None or price_value<=0
                    or not minute<=ts_value<minute+60 or not ts_value<=received_value<=now
                    or received_value-ts_value>5):
                continue
            valid.append((ts_value,price_value,received_value))
        if not valid:
            return None
        return dict(minute=minute,o=valid[0][1],h=max(row[1] for row in valid),
                    l=min(row[1] for row in valid),c=valid[-1][1],
                    first_ts=valid[0][0],last_ts=valid[-1][0],received=valid[-1][2],n=len(valid))

    def _observation(self,db,asset,bar,now,source,*,forming):
        if bar is None or bar['n']<2:
            return None
        minute = bar['minute']
        if forming:
            if now-bar['last_ts']>5 or now-bar['received']>5:
                return None
        elif bar['first_ts']>minute+10 or bar['last_ts']<minute+50:
            return None
        price_range = bar['h']-bar['l']
        body = bar['c']-bar['o']
        baseline = self._baseline(db,asset,minute,now,source)
        body_ratio = _ratio(abs(body),baseline['median_body'],baseline['epsilon']) if baseline['complete'] else None
        range_ratio = _ratio(price_range,baseline['median_range'],baseline['epsilon']) if baseline['complete'] else None
        absolute = price_range>ABSOLUTE_THRESHOLD
        relative = any(value is not None and value>=float(RELATIVE_THRESHOLD) for value in (body_ratio,range_ratio))
        if not absolute and not relative:
            return None
        direction = 'up' if body>0 else 'down' if body<0 else 'mixed'
        return dict(minute=minute,range=float(price_range),body=float(body),direction=direction,
                    marker=MARKERS[direction],forming=forming,threshold=float(ABSOLUTE_THRESHOLD),
                    body_ratio=body_ratio,range_ratio=range_ratio,
                    threshold_type='both' if absolute and relative else 'absolute' if absolute else 'relative',
                    baseline_n=baseline['n'],baseline_complete=baseline['complete'],
                    baseline_as_of=baseline['as_of'],rule_version=VERSION,
                    relative_threshold=float(RELATIVE_THRESHOLD),last_stream_ts=bar['last_ts'])

    def detect(self,db,asset,now,source_key):
        """Current impulse first, otherwise previous close within five seconds.

        A forming candle needs two stream observations and a current last tick.
        The previous minute must be complete and is considered only while the
        new minute already has a fresh stream observation. Baselines contain
        exactly twenty complete consecutive minutes before the target candle.
        """
        now = _number(now)
        if now is None or now<=0 or not is_currency_pair(asset) or not isinstance(source_key,str) or not source_key:
            return None
        if self._last_now is not None and now<self._last_now:
            self.cache.clear()
        self._last_now = now
        minute = int(now//60)*60
        try:
            current = self._bar(db,asset,minute,now)
            if (not current or not 0<=now-current['last_ts']<=5
                    or not 0<=now-current['received']<=5):
                return None
            result = self._observation(db,asset,current,now,source_key,forming=True)
            if result:
                return result
            if now-minute<=5:
                previous = self._bar(db,asset,minute-60,now)
                return self._observation(db,asset,previous,now,source_key,forming=False)
        except (sqlite3.Error,ValueError,OverflowError,InvalidOperation):
            return None
        return None
