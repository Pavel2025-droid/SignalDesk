"""Signal Desk 2.0: offline-first, paper-only research core."""
from __future__ import annotations
import csv
import math
import sqlite3
import statistics
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

SCHEMA = '''
CREATE TABLE IF NOT EXISTS ticks (asset TEXT NOT NULL, ts INTEGER NOT NULL, price REAL NOT NULL CHECK(price>0), source TEXT NOT NULL, PRIMARY KEY(asset,ts,source));
CREATE TABLE IF NOT EXISTS predictions (id INTEGER PRIMARY KEY AUTOINCREMENT, asset TEXT NOT NULL, created_ts INTEGER NOT NULL, expiry_ts INTEGER NOT NULL, entry_price REAL NOT NULL, direction TEXT NOT NULL, probability REAL, status TEXT NOT NULL DEFAULT 'PENDING', exit_price REAL, outcome TEXT, model TEXT NOT NULL, source TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS payouts (asset TEXT NOT NULL, ts INTEGER NOT NULL, rate REAL NOT NULL CHECK(rate>=0 AND rate<=10), source TEXT NOT NULL, PRIMARY KEY(asset,ts,source));
CREATE TABLE IF NOT EXISTS paper_trades (id INTEGER PRIMARY KEY AUTOINCREMENT, prediction_id INTEGER NOT NULL UNIQUE, stake REAL NOT NULL CHECK(stake>0), payout_rate REAL NOT NULL, opened_ts INTEGER NOT NULL, balance_before REAL NOT NULL, balance_after REAL, pnl REAL, status TEXT NOT NULL DEFAULT 'OPEN', FOREIGN KEY(prediction_id) REFERENCES predictions(id));
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS news_events (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 event_key TEXT NOT NULL UNIQUE,
 scheduled_ts INTEGER NOT NULL,
 published_ts INTEGER,
 received_ts INTEGER,
 asset_pattern TEXT NOT NULL,
 impact TEXT NOT NULL CHECK(impact IN ('LOW','MEDIUM','HIGH')),
 title TEXT NOT NULL,
 source TEXT NOT NULL,
 first_seen_ts INTEGER,
 CHECK(published_ts IS NULL OR received_ts IS NOT NULL),
 CHECK(published_ts IS NULL OR received_ts >= published_ts)
);
CREATE INDEX IF NOT EXISTS ix_news_scheduled ON news_events(scheduled_ts);
CREATE INDEX IF NOT EXISTS ix_news_received ON news_events(received_ts);
CREATE UNIQUE INDEX IF NOT EXISTS uq_predictions_snapshot ON predictions(asset,created_ts,source,model);
'''

@dataclass(frozen=True)
class Quote:
    asset: str
    ts: int
    price: float
    source: str = 'csv'


def connect(path: str | Path):
    db = sqlite3.connect(str(path))
    db.execute('PRAGMA foreign_keys=ON')
    db.executescript(SCHEMA)
    # Additive migration for databases created by 2.2.
    cols = {r[1] for r in db.execute('PRAGMA table_info(news_events)')}
    if 'first_seen_ts' not in cols:
        db.execute('ALTER TABLE news_events ADD COLUMN first_seen_ts INTEGER')
    # Legacy payout table permits rates up to 10. Enforce the application limit
    # for both direct SQL writes and existing databases without destructive rebuild.
    db.executescript("""
    CREATE TRIGGER IF NOT EXISTS payout_rate_insert_guard
    BEFORE INSERT ON payouts
    WHEN NEW.rate IS NULL OR typeof(NEW.rate) NOT IN ('real','integer')
         OR NEW.rate < 0 OR NEW.rate > 1
    BEGIN SELECT RAISE(ABORT, 'payout rate must be between 0 and 1'); END;
    CREATE TRIGGER IF NOT EXISTS payout_rate_update_guard
    BEFORE UPDATE OF rate ON payouts
    WHEN NEW.rate IS NULL OR typeof(NEW.rate) NOT IN ('real','integer')
         OR NEW.rate < 0 OR NEW.rate > 1
    BEGIN SELECT RAISE(ABORT, 'payout rate must be between 0 and 1'); END;
    CREATE TRIGGER IF NOT EXISTS paper_rate_insert_guard
    BEFORE INSERT ON paper_trades
    WHEN NEW.payout_rate IS NULL OR typeof(NEW.payout_rate) NOT IN ('real','integer')
         OR NEW.payout_rate < 0 OR NEW.payout_rate > 1
    BEGIN SELECT RAISE(ABORT, 'paper payout rate must be between 0 and 1'); END;
    CREATE TRIGGER IF NOT EXISTS paper_rate_update_guard
    BEFORE UPDATE OF payout_rate ON paper_trades
    WHEN NEW.payout_rate IS NULL OR typeof(NEW.payout_rate) NOT IN ('real','integer')
         OR NEW.payout_rate < 0 OR NEW.payout_rate > 1
    BEGIN SELECT RAISE(ABORT, 'paper payout rate must be between 0 and 1'); END;
    """)
    db.execute("INSERT OR IGNORE INTO settings VALUES ('initial_balance','1000.0')")
    db.commit()
    return db


def import_csv(db, filename):
    """CSV columns: asset,ts,price; timestamp is Unix UTC seconds."""
    count = 0
    records = []
    with open(filename, newline='', encoding='utf-8-sig') as f:
        reader = csv.DictReader(f)
        if not {'asset','ts','price'} <= set(reader.fieldnames or []):
            raise ValueError('CSV must contain asset,ts,price')
        for row in reader:
            asset = row['asset'].strip()
            ts = int(row['ts'])
            price = float(row['price'])
            if not asset or not math.isfinite(price) or price <= 0:
                raise ValueError('Invalid asset or price')
            records.append((asset, ts, price, 'csv'))
    with db:
        before = db.total_changes
        db.executemany('INSERT OR IGNORE INTO ticks VALUES (?,?,?,?)', records)
        count = db.total_changes - before
    return count


def assets(db):
    return [r[0] for r in db.execute('SELECT DISTINCT asset FROM ticks ORDER BY asset')]


def recent(db, asset, limit=120, source=None):
    if source is None:
        sources = [r[0] for r in db.execute('SELECT DISTINCT source FROM ticks WHERE asset=?', (asset,))]
        if len(sources) != 1:
            return []
        source = sources[0]
    return list(reversed(db.execute('SELECT ts,price FROM ticks WHERE asset=? AND source=? ORDER BY ts DESC LIMIT ?', (asset,source,limit)).fetchall()))


def latest_payout(db, asset, ts, max_age=300):
    row = db.execute('SELECT ts,rate FROM payouts WHERE asset=? AND ts<=? ORDER BY ts DESC LIMIT 1', (asset,ts)).fetchone()
    return row[1] if row and ts-row[0] <= max_age else None


def add_payout(db, asset, ts, rate, source='manual'):
    if not math.isfinite(rate) or not (0 <= rate <= 1):
        raise ValueError('Invalid payout')
    db.execute('INSERT OR REPLACE INTO payouts VALUES (?,?,?,?)', (asset,ts,rate,source))
    db.commit()


def breakeven(rate):
    return 1 / (1 + rate)


def expected_value(stake, win_probability, payout_rate):
    return stake * (win_probability * payout_rate - (1-win_probability))


def predict(db, asset, asof=None, source=None):
    """Transparent baseline; not a validated profitable model. No future rows used."""
    if asof is None:
        row = (db.execute('SELECT MAX(ts) FROM ticks WHERE asset=? AND source=?', (asset,source)) if source is not None else db.execute('SELECT MAX(ts) FROM ticks WHERE asset=?', (asset,))).fetchone()
        asof = row[0]
    if asof is None:
        return None
    if source is None:
        sources = db.execute('SELECT DISTINCT source FROM ticks WHERE asset=? AND ts<=?', (asset,asof)).fetchall()
        if len(sources) != 1:
            return {'status':'NO SIGNAL','reason':'Select one unambiguous quote source'}
        source = sources[0][0]
    rows = db.execute('SELECT ts,price,source FROM ticks WHERE asset=? AND source=? AND ts<=? ORDER BY ts DESC LIMIT 35', (asset,source,asof)).fetchall()
    if len(rows) < 30:
        return {'status':'NO SIGNAL','reason':'Need at least 30 observations'}
    rows.reverse()
    if rows[-1][0] - rows[-30][0] > 300:
        return {'status':'NO SIGNAL','reason':'Insufficient recent data coverage'}
    if any(rows[i][0] <= rows[i-1][0] for i in range(1,len(rows))):
        return {'status':'NO SIGNAL','reason':'Non-increasing timestamps'}
    if rows[-1][0] < asof-15:
        return {'status':'NO SIGNAL','reason':'Stale quote'}
    # News guard is conservative: planned high-impact events are visible in advance;
    # unexpected events only become visible after their actual receipt timestamp.
    news = news_risk(db, asset, asof)
    if news['blocked']:
        return {'status':'NO SIGNAL','reason':'NEWS RISK: '+news['reason']}
    prices = [r[1] for r in rows]
    short = statistics.mean(prices[-10:])
    long = statistics.mean(prices[-30:])
    diff = (short-long)/long
    # Deliberately conservative: no fabricated probability calibration.
    if abs(diff) < 0.0002:
        return {'status':'NO SIGNAL','reason':'Weak trend'}
    direction = 'UP' if diff > 0 else 'DOWN'
    return {'status':'CANDIDATE','direction':direction,'probability':None,'price':prices[-1], 'ts':rows[-1][0], 'source':rows[-1][2], 'reason':'Uncalibrated moving-average baseline'}


def record_prediction(db, asset, candidate):
    if candidate.get('status') != 'CANDIDATE':
        raise ValueError('Only candidate predictions may be recorded')
    # Probability remains null until a validated calibration model exists.
    with db:
        cur = db.execute('INSERT INTO predictions(asset,created_ts,expiry_ts,entry_price,direction,probability,model,source) VALUES (?,?,?,?,?,?,?,?)',
                     (asset,candidate['ts'],candidate['ts']+60,candidate['price'],candidate['direction'],None,'MA10_MA30_UNCALIBRATED',candidate['source']))
    return cur.lastrowid


def balance(db):
    initial = float(db.execute("SELECT value FROM settings WHERE key='initial_balance'").fetchone()[0])
    pnl = db.execute('SELECT COALESCE(SUM(pnl),0) FROM paper_trades WHERE status="CLOSED"').fetchone()[0]
    return initial + pnl


def open_paper(db, prediction_id, stake, payout_rate):
    if not isinstance(stake, (int, float)) or isinstance(stake, bool) or not math.isfinite(stake) or stake <= 0:
        raise ValueError('Invalid stake')
    if not isinstance(payout_rate, (int, float)) or isinstance(payout_rate, bool) or not math.isfinite(payout_rate) or not 0 <= payout_rate <= 1:
        raise ValueError('Invalid payout')
    nested = db.in_transaction
    db.execute('SAVEPOINT sd_open' if nested else 'BEGIN IMMEDIATE')
    try:
        pred = db.execute('SELECT created_ts,status FROM predictions WHERE id=?', (prediction_id,)).fetchone()
        if pred is None or pred[1] != 'PENDING':
            raise ValueError('Prediction not available')
        available = balance(db) - db.execute('SELECT COALESCE(SUM(stake),0) FROM paper_trades WHERE status="OPEN"').fetchone()[0]
        if stake > available:
            raise ValueError('Insufficient paper balance')
        db.execute('INSERT INTO paper_trades(prediction_id,stake,payout_rate,opened_ts,balance_before) VALUES (?,?,?,?,?)',
                   (prediction_id, stake, payout_rate, pred[0], balance(db)))
        db.commit()
    except BaseException:
        db.rollback()
        raise


def settle(db, asset):
    """Atomically settle eligible predictions and recalculate all paper balances.

    Settlement uses the first quote in [expiry, expiry + 15] from the
    prediction's original source. This is a research convention, not a
    verified Pocket Option expiry rule.
    """
    nested = db.in_transaction
    db.execute('SAVEPOINT sd_settle' if nested else 'BEGIN IMMEDIATE')
    done = 0
    try:
        pending = db.execute(
            'SELECT id,expiry_ts,entry_price,direction,source FROM predictions '
            'WHERE asset=? AND status="PENDING" ORDER BY expiry_ts,id',
            (asset,)
        ).fetchall()
        for pid, expiry, entry, direction, source in pending:
            row = db.execute(
                'SELECT ts,price FROM ticks WHERE asset=? AND source=? '
                'AND ts>=? AND ts<=? ORDER BY ts LIMIT 1',
                (asset, source, expiry, expiry + 15)
            ).fetchone()
            if row is None:
                continue
            exit_price = row[1]
            result = ('TIE' if exit_price == entry else
                      'WIN' if (exit_price > entry) == (direction == 'UP') else 'LOSS')
            db.execute(
                'UPDATE predictions SET status="SETTLED",exit_price=?,outcome=? WHERE id=?',
                (exit_price, result, pid)
            )
            trade = db.execute(
                'SELECT stake,payout_rate FROM paper_trades '
                'WHERE prediction_id=? AND status="OPEN"', (pid,)
            ).fetchone()
            if trade:
                stake, rate = trade
                pnl = stake * rate if result == 'WIN' else (-stake if result == 'LOSS' else 0.0)
                db.execute(
                    'UPDATE paper_trades SET status="CLOSED",pnl=? WHERE prediction_id=?',
                    (pnl, pid)
                )
            done += 1
        initial = float(db.execute(
            "SELECT value FROM settings WHERE key='initial_balance'"
        ).fetchone()[0])
        running = initial
        closed = db.execute(
            'SELECT id,pnl FROM paper_trades WHERE status="CLOSED" ORDER BY id'
        ).fetchall()
        for tid, pnl in closed:
            running += pnl
            db.execute('UPDATE paper_trades SET balance_after=? WHERE id=?',
                       (running, tid))
        db.execute('RELEASE SAVEPOINT sd_settle') if nested else db.commit()
    except BaseException:
        if nested:
            db.execute('ROLLBACK TO SAVEPOINT sd_settle')
            db.execute('RELEASE SAVEPOINT sd_settle')
        else:
            db.rollback()
        raise
    return done


def trade_stats(db):
    rows = db.execute('SELECT t.pnl, p.outcome FROM paper_trades t JOIN predictions p ON p.id=t.prediction_id WHERE t.status="CLOSED"').fetchall()
    wins = sum(x[1]=='WIN' for x in rows)
    losses = sum(x[1]=='LOSS' for x in rows)
    return {'closed':len(rows),'wins':wins,'losses':losses,'pnl':sum(x[0] for x in rows),'balance':balance(db)}


def progression(stakes=(1,3,9,27), payout=0.92):
    running=0.0
    result=[]
    for stake in stakes:
        result.append({'stake':stake,'pnl_if_win_now':running+stake*payout})
        running-=stake
    return {'steps':result,'all_losses':running,'reserve':sum(stakes)}


# News is ingested from an explicit CSV export; no unverified scraping/API access.
def import_news_csv(db, filename):
    """CSV: event_key,scheduled_ts,published_ts,received_ts,asset_pattern,impact,title,source.
    Empty published_ts/received_ts represent a scheduled event not yet published.
    asset_pattern is comma-separated uppercase asset/currency tokens, or ALL.
    All timestamps are Unix UTC seconds. Import is atomic.
    """
    required = {'event_key','scheduled_ts','published_ts','received_ts','asset_pattern','impact','title','source'}
    records = []
    with open(filename, newline='', encoding='utf-8-sig') as f:
        reader = csv.DictReader(f)
        if not required <= set(reader.fieldnames or []):
            raise ValueError('News CSV missing columns: '+', '.join(sorted(required-set(reader.fieldnames or []))))
        for row in reader:
            key=row['event_key'].strip(); title=row['title'].strip(); source=row['source'].strip()
            impact=row['impact'].strip().upper()
            pattern=row['asset_pattern'].strip().upper()
            if not key or not title or not source or not pattern or impact not in ('LOW','MEDIUM','HIGH'):
                raise ValueError('Invalid news event')
            scheduled=int(row['scheduled_ts'])
            published=int(row['published_ts']) if row['published_ts'].strip() else None
            received=int(row['received_ts']) if row['received_ts'].strip() else None
            if (published is None) != (received is None):
                raise ValueError('Published and received timestamps must both be present or absent')
            if published is not None and received < published:
                raise ValueError('News cannot be received before publication')
            first_seen_raw = row.get('first_seen_ts')
            first_seen = int(first_seen_raw) if first_seen_raw and first_seen_raw.strip() else None
            if first_seen is not None and first_seen > scheduled and published is None:
                raise ValueError('Calendar event first seen after scheduled time')
            records.append((key,scheduled,published,received,pattern,impact,title,source,first_seen))
    with db:
        before=db.total_changes
        db.executemany('INSERT OR IGNORE INTO news_events(event_key,scheduled_ts,published_ts,received_ts,asset_pattern,impact,title,source,first_seen_ts) VALUES (?,?,?,?,?,?,?,?,?)',records)
        return db.total_changes-before


def _matches_asset(pattern, asset):
    """Exact currency token or exact asset match, never substring matching."""
    import re
    asset=asset.upper()
    asset_tokens=set(re.findall(r'[A-Z]{3,}',asset))
    # For EUR/USD OTC, regex yields EUR, USD, OTC.
    return any(token == 'ALL' or token == asset or token in asset_tokens
               for token in (part.strip() for part in pattern.upper().split(',')))


def news_risk(db, asset, asof, before=120, after=180):
    """Fail closed around scheduled HIGH-impact events, and received breaking news.
    Only rows whose scheduled or received timestamps are already knowable at `asof`
    are used. CSV scheduled events are assumed to have been published as a calendar
    in advance; backtests must NOT import subsequently revised schedules as historical.
    """
    if asof is None:
        return {'blocked':False,'reason':''}
    events=db.execute("""SELECT scheduled_ts,published_ts,received_ts,asset_pattern,impact,title,first_seen_ts
                          FROM news_events WHERE impact='HIGH'
                          AND ((scheduled_ts BETWEEN ? AND ?)
                               OR (received_ts IS NOT NULL AND received_ts BETWEEN ? AND ?))""",
                      (asof-after,asof+before,asof-after,asof)).fetchall()
    for scheduled,published,received,pattern,impact,title,first_seen in events:
        if not _matches_asset(pattern,asset):
            continue
        if published is None and first_seen is not None and first_seen <= asof and scheduled-before <= asof <= scheduled+after:
            return {'blocked':True,'reason':'scheduled high-impact event: '+title}
        if received is not None and received <= asof <= received+after:
            return {'blocked':True,'reason':'received breaking news: '+title}
    return {'blocked':False,'reason':''}
