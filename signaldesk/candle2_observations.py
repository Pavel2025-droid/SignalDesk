"""Independent in-progress 2-minute price observations, never orders."""
import math
import statistics

PERIOD = 120
HISTORY = 50
MIN_EXTENSION = 0.25  # Quarter of the typical closed candle's range above the high.
QUOTE_MAX_AGE = 5
PAYOUT_MAX_AGE = 300


def detect(db, asset, now):
    if not math.isfinite(now) or now <= 0:
        return None
    start = int(now // PERIOD) * PERIOD
    # Require a fresh crossing and continued growth in the current candle.
    rows = db.execute("""SELECT ts,price,received FROM quotes
        WHERE asset=? AND kind='stream' AND ts>=? AND ts<=? AND received BETWEEN ts AND ?
        AND received-ts<=5 ORDER BY ts LIMIT 4097""",
        (asset,max(start,now-QUOTE_MAX_AGE),now,now)).fetchall()
    if not (3 <= len(rows) <= 4096):
        return None
    if not all(math.isfinite(row[1]) and row[1]>0 for row in rows):
        return None
    a,b,c = rows[-3:]
    if not (a[0]<b[0]<c[0] and a[1]<b[1]<c[1]):
        return None
    parts = db.execute("""SELECT minute,o,h,l,c,first_ts,last_ts,n
        FROM bars WHERE asset=? AND minute>=? AND minute<? ORDER BY minute DESC""",
        (asset,start-HISTORY*PERIOD,start)).fetchall()
    by_minute = {p[0]:p for p in parts}
    ranges = []
    highs = []
    for offset in range(1,HISTORY+1):
        m=start-offset*PERIOD
        one,two=by_minute.get(m),by_minute.get(m+60)
        if one is None or two is None or not all(
                p[7]>=2 and 0<=p[5]-p[0]<=10 and 50<=p[6]-p[0]<60
                and all(math.isfinite(x) and x>0 for x in p[1:5])
                and p[3]<=p[1]<=p[2] and p[3]<=p[4]<=p[2] for p in (one,two)):
            return None  # All 50 closed candles must be consecutive and complete.
        high=max(one[2],two[2])
        highs.append(high)
        ranges.append(high-min(one[3],two[3]))
    level=max(highs)
    close=c[1]
    if b[1]<=level or not any(row[1]<=level for row in rows[:-2]):
        return None
    typical=statistics.median(ranges)
    if typical<=max(level*1e-12,1e-12) or close-level<MIN_EXTENSION*typical:
        return None
    return dict(minute=start,forming=True,candle2=True,direction='up',marker='🟢',
                ratio=(close-level)/typical,level=level,price=close,
                breakout_pct=100*(close-level)/level,baseline_n=HISTORY,end=start+PERIOD)


class ObservationLimiter:
    """At most one independent alert per minute globally and one per asset/bar."""

    def __init__(self,db):
        self.db=db
        with db:
            db.execute("""CREATE TABLE IF NOT EXISTS candle2_observation_claims(
                minute INTEGER PRIMARY KEY,asset TEXT NOT NULL,bar_start INTEGER NOT NULL,
                UNIQUE(asset,bar_start))""")
    def available(self,asset,start,now):
        return not self.db.execute("""SELECT 1 FROM candle2_observation_claims
            WHERE minute=? OR (asset=? AND bar_start=?)""",(int(now//60),asset,start)).fetchone()
    def reserve(self,asset,start,now):
        if not start<=now<start+PERIOD:
            return False
        with self.db:
            return bool(self.db.execute("INSERT OR IGNORE INTO candle2_observation_claims VALUES (?,?,?)",
                (int(now//60),asset,start)).rowcount)


def message(asset, spike, payout, now):
    return (f"{asset} {spike['marker']} · 2 мин · пробой вверх"
            f"\nЦена {spike['price']:.10g} · максимум 50 свечей {spike['level']:.10g}"
            f"\nВыше максимума на {spike['breakout_pct']:.3g}% · выплата {payout:g}%"
            f"\nДо закрытия {max(0,int(spike['end']-now))} с · наблюдение, не прогноз")
