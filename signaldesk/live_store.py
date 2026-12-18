"""Separate live quote history; all database calls belong to the GUI thread."""
import math
import re
import time
from .chart import Candle

LIVE_PREFIX = 'PO_DEMO_LIVE:'
SOURCE = 'demo-api-eu.po.market'
MAX_QUOTES = 100_000
SYMBOL = re.compile(r'#?[A-Za-z0-9_.-]{1,80}\Z')


def live_asset(asset):
    return isinstance(asset, str) and asset.startswith(LIVE_PREFIX)


class LiveStore:
    def __init__(self, db, limit=MAX_QUOTES):
        if type(limit) is not int or limit <= 0:
            raise ValueError('Invalid live history limit')
        self.db = db
        self.limit = limit
        db.execute('''CREATE TABLE IF NOT EXISTS live_quotes (
            asset TEXT NOT NULL, ts REAL NOT NULL, price REAL NOT NULL,
            kind TEXT NOT NULL, received_at REAL NOT NULL, source TEXT NOT NULL, raw_ts REAL NOT NULL,
            PRIMARY KEY(asset,ts), CHECK(price>0), CHECK(kind IN ('history','stream'))
        )''')
        db.commit()
        # This object is the sole writer for the provider's live rows. Load
        # exact counts once, then update them only after committed inserts/deletes.
        # Both catalog refresh and retention avoid scanning the complete history.
        self._counts = dict(db.execute(
            'SELECT asset,COUNT(*) FROM live_quotes WHERE source=? GROUP BY asset', (SOURCE,)))

    def add(self, quotes, received_at=None):
        received_at = time.time() if received_at is None else received_at
        try:
            valid_receipt = type(received_at) in (int, float) and math.isfinite(received_at)
        except OverflowError:
            valid_receipt = False
        if not valid_receipt:
            raise ValueError('A finite live receipt timestamp is required')
        rows = []
        for q in quotes:
            if (not isinstance(q, dict) or not isinstance(q.get('asset'), str)
                    or SYMBOL.fullmatch(q['asset']) is None
                    or q.get('kind') not in ('history', 'stream')):
                raise ValueError('Unsupported live quote')
            if any(isinstance(q[k], bool) or not isinstance(q[k], (int, float))
                   or not math.isfinite(q[k]) or q[k] <= 0 for k in ('ts', 'price')):
                raise ValueError('Invalid live quote')
            if q['ts'] > received_at + 30:
                raise ValueError('Future live quote')
            raw_ts = q.get('raw_ts', q['ts'])
            if type(raw_ts) not in (float, int) or not math.isfinite(raw_ts) or raw_ts <= 0:
                raise ValueError('Invalid source timestamp')
            rows.append((q['asset'], q['ts'], q['price'], q['kind'], received_at, SOURCE, raw_ts))
        if not rows:
            return
        grouped = {}
        for row in rows:
            grouped.setdefault(row[0], []).append(row)
        next_counts = self._counts.copy()
        with self.db:
            for asset, batch in grouped.items():
                before = self.db.total_changes
                self.db.executemany('INSERT OR IGNORE INTO live_quotes VALUES (?,?,?,?,?,?,?)', batch)
                inserted = self.db.total_changes - before
                count = next_counts.get(asset, 0) + inserted
                # Updating an existing history row is not a new observation.
                # Keep this separate from INSERT so duplicates cannot inflate
                # retention counts and cause valid recent prices to be deleted.
                self.db.executemany('''UPDATE live_quotes SET price=?,received_at=?,raw_ts=?,kind='stream'
                    WHERE asset=? AND source=? AND ts=? AND kind='history' ''',
                    [(row[2], row[4], row[6], asset, SOURCE, row[1])
                     for row in batch if row[3] == 'stream'])
                overflow = max(0, count - self.limit)
                if overflow:
                    deleted = self.db.execute('''DELETE FROM live_quotes WHERE rowid IN (
                        SELECT rowid FROM live_quotes WHERE asset=? AND source=? ORDER BY ts LIMIT ?
                    )''', (asset, SOURCE, overflow)).rowcount
                    if deleted != overflow:
                        raise ValueError('Live retention could not enforce the history limit')
                    count -= deleted
                next_counts[asset] = count
        self._counts = next_counts

    def assets(self):
        return [LIVE_PREFIX + asset for asset, count in sorted(self._counts.items()) if count > 0]

    def chart(self, asset, minutes=45, *, interval=60):
        # Keep the historical "minutes" argument as the number of visible bins.
        if type(interval) is not int or interval not in (60, 120, 300):
            raise ValueError('Supported chart intervals are 60, 120 and 300 seconds')
        native = asset.removeprefix(LIVE_PREFIX)
        last = self.db.execute('SELECT MAX(ts) FROM live_quotes WHERE asset=? AND source=?',
                               (native, SOURCE)).fetchone()[0]
        if last is None:
            return [], None
        start = int(last // interval) * interval - (minutes - 1) * interval
        rows = self.db.execute('SELECT ts,price FROM live_quotes WHERE asset=? AND source=? AND ts>=? ORDER BY ts',
                               (native, SOURCE, start)).fetchall()
        candles = []
        for ts, price in rows:
            bucket = int(ts // interval) * interval
            if not candles or candles[-1].ts != bucket:
                candles.append(Candle(bucket, price, price, price, price, 1))
            else:
                old = candles[-1]
                candles[-1] = Candle(bucket, old.open, max(old.high, price),
                                      min(old.low, price), price, old.observations + 1)
        return candles, rows[-1]


def feed_is_fresh(state, stream_ts, received_monotonic, *, utc=None, monotonic=None):
    utc = time.time() if utc is None else utc
    monotonic = time.monotonic() if monotonic is None else monotonic
    return (state == 'live' and stream_ts is not None and received_monotonic is not None
            and 0 <= monotonic - received_monotonic <= 10
            and -5 <= utc - stream_ts <= 10)
