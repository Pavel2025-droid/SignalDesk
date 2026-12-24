"""Frozen prospective comparisons on a common minute grid; never sends orders.

Every strategy sees one sealed opportunity, price and payout. Abstention is zero
on that opportunity, not a secretly removed row. This is PAPER evidence only.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
import math
import stat
from pathlib import Path
import sqlite3
import time

from .atomic_status import atomic_json
from .instance import InstanceLock
from .learning_data import _payout
from .atomic_files import atomic_write_text as _atomic_write
from .signal_receipts import source_key
from .signal_selection import is_currency_pair

VERSION = 'frozen_strategy_lab_v1'
STOP = 'stop.request'
STRATEGIES = ('sma3_10', 'ema5_20', 'donchian20', 'rsi14', 'momentum5')
BENCHMARKS = ('previous_candle', 'random_direction')
ALL_RULES = STRATEGIES + BENCHMARKS
MAX_QUOTES = 20000
DEFINITIONS = dict(version=VERSION, bar_count=21, capture_seconds=5,
    maximum_receipt_delay=5, maximum_tick_gap=10, minimum_payout=92,
    settlement_seconds=5, settlement_grace=2,
    grid='one opportunity per asset and UTC minute; actual recorded creation within first five seconds',
    sma3_10='sign(mean(last3 closes)-mean(last10 closes)); equal abstains',
    ema5_20='sign(EMA5-EMA20) on exactly21 closes; each seeded by arithmetic mean of first N closes',
    donchian20='last completed close above previous20 highs calls; below previous20 lows puts; otherwise abstain',
    rsi14='simple mean gains/losses over last14 differences; <=30 calls; >=70 puts; flat RSI50 abstains',
    momentum5='sign(last close-close five completed minutes earlier); equal abstains',
    previous_candle='sign(last closed candle close-open); flat abstains',
    random_direction='sha256(source_key,asset,minute,protocol_hash) parity; fixed before outcome')


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def _hash(value):
    return hashlib.sha256(_json(value).encode('utf-8')).hexdigest()


PROTOCOL_HASH = _hash(DEFINITIONS)


def _number(value):
    return type(value) in (int, float) and math.isfinite(value)


def _same(a, b):
    return _number(a) and _number(b) and math.isclose(a, b, rel_tol=1e-12, abs_tol=1e-8)


class LabError(ValueError):
    def __init__(self, reason, diagnostics=None):
        super().__init__(reason)
        self.diagnostics = diagnostics


class Cancelled(RuntimeError):
    pass


class Budget:
    def __init__(self, path, seconds):
        self.path = path
        self.deadline = time.monotonic() + seconds
        self.reason = None

    def cancelled(self):
        if self.reason is None:
            if self.path.exists():self.reason = 'STRATEGY_LAB_STOP_REQUESTED'
            elif time.monotonic() >= self.deadline:self.reason = 'STRATEGY_LAB_BUDGET_EXCEEDED'
        return self.reason is not None

    def check(self):
        if self.cancelled():raise Cancelled(self.reason)


def _schema(db):
    db.executescript('''
      CREATE TABLE IF NOT EXISTS lab_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS registrations(
        version TEXT PRIMARY KEY,protocol_hash TEXT NOT NULL,definition_json TEXT NOT NULL,registered_at REAL NOT NULL);
      CREATE TABLE IF NOT EXISTS attempts(
        minute INTEGER NOT NULL,asset TEXT NOT NULL,reason TEXT NOT NULL,observed_at REAL NOT NULL,
        PRIMARY KEY(minute,asset));
      CREATE TABLE IF NOT EXISTS capture_windows(
        minute INTEGER PRIMARY KEY,observed_at REAL NOT NULL,available_assets INTEGER NOT NULL,
        attempted_assets INTEGER NOT NULL,captured_assets INTEGER NOT NULL,remaining_assets INTEGER NOT NULL,reason TEXT NOT NULL,assets_json TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS opportunities(
        id INTEGER PRIMARY KEY,asset TEXT NOT NULL,minute INTEGER NOT NULL,created REAL NOT NULL,due REAL NOT NULL,
        payload_json TEXT NOT NULL,payload_sha256 TEXT NOT NULL,UNIQUE(asset,minute));
      CREATE TABLE IF NOT EXISTS receipt_commits(
        opportunity_id INTEGER PRIMARY KEY,committed_at REAL NOT NULL,valid INTEGER NOT NULL,reason TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS evaluations(
        opportunity_id INTEGER PRIMARY KEY,due REAL NOT NULL,status TEXT NOT NULL,reason TEXT NOT NULL,
        evaluated_at REAL NOT NULL);
      CREATE TABLE IF NOT EXISTS formation_diagnostics(
        opportunity_id INTEGER NOT NULL,code TEXT NOT NULL,details_json TEXT NOT NULL,
        PRIMARY KEY(opportunity_id,code));
      CREATE INDEX IF NOT EXISTS evaluation_pending_due ON evaluations(status,due,opportunity_id);
      CREATE TABLE IF NOT EXISTS outcomes(
        opportunity_id INTEGER PRIMARY KEY,exit_ts REAL NOT NULL,exit_price REAL NOT NULL,
        exit_received REAL NOT NULL,evidence_json TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS strategy_returns(
        opportunity_id INTEGER NOT NULL,strategy TEXT NOT NULL,asset TEXT NOT NULL,
        created REAL NOT NULL,due REAL NOT NULL,payout REAL NOT NULL,direction TEXT,
        outcome TEXT NOT NULL,unit_return REAL NOT NULL,PRIMARY KEY(opportunity_id,strategy));
      CREATE INDEX IF NOT EXISTS strategy_return_time ON strategy_returns(strategy,created,due);
    ''')
    for table in ('registrations', 'attempts', 'opportunities', 'receipt_commits', 'outcomes', 'strategy_returns', 'formation_diagnostics'):
        for action in ('UPDATE', 'DELETE'):
            db.execute(f"CREATE TRIGGER IF NOT EXISTS {table}_no_{action.lower()} BEFORE {action} ON {table} "
                       "BEGIN SELECT RAISE(ABORT,'strategy evidence is immutable'); END")
    db.execute("CREATE TRIGGER IF NOT EXISTS evaluation_final_no_update BEFORE UPDATE ON evaluations WHEN OLD.status!='PENDING' BEGIN SELECT RAISE(ABORT,'final evaluation is immutable'); END")
    db.execute("CREATE TRIGGER IF NOT EXISTS evaluation_no_delete BEFORE DELETE ON evaluations BEGIN SELECT RAISE(ABORT,'evaluation is immutable'); END")
    db.commit()


def _meta(db, key, default=None):
    row = db.execute('SELECT value FROM lab_meta WHERE key=?', (key,)).fetchone()
    return json.loads(row[0]) if row else default


def _put(db, key, value):
    db.execute('INSERT OR REPLACE INTO lab_meta VALUES (?,?)', (key, _json(value)))


def _source_info(path):
    path = path.resolve(strict=True)
    stat = path.stat()
    return dict(path=str(path), identity=dict(device=stat.st_dev, inode=stat.st_ino),
                source_key=source_key(path))


def _state_path(folder):
    """Reject pre-existing aliases before touching any managed output file."""
    state = folder/'strategy_lab'
    managed = ('lab.sqlite3', 'lab.sqlite3-wal', 'lab.sqlite3-shm', 'lab.sqlite3-journal',
               'cycle.lock', 'worker.lock', STOP, 'status.json', 'metrics.json', 'report.md')
    source = folder/'analysis.sqlite3'
    try:
        if state.resolve() != state or state.is_symlink():raise LabError('UNSAFE_STRATEGY_OUTPUT_ALIAS')
        if state.exists() and not state.is_dir():raise LabError('UNSAFE_STRATEGY_OUTPUT_ALIAS')
        paths = (state, *(state/name for name in managed))
        protected = (source, source.resolve())
        protected = tuple(p.with_name(p.name+suffix) for p in protected
                          for suffix in ('', '-wal', '-shm', '-journal'))
        for path in paths:
            try:info = path.lstat()
            except FileNotFoundError:continue
            if (stat.S_ISLNK(info.st_mode) or
                    getattr(info, 'st_file_attributes', 0) & getattr(stat, 'FILE_ATTRIBUTE_REPARSE_POINT', 0x400)):
                raise LabError('UNSAFE_STRATEGY_OUTPUT_ALIAS')
            if path != state:
                if path.resolve().parent != state or info.st_nlink > 1:
                    raise LabError('UNSAFE_STRATEGY_OUTPUT_ALIAS')
                if any(p.exists() and path.samefile(p) for p in protected):
                    raise LabError('UNSAFE_STRATEGY_OUTPUT_ALIAS')
        return state
    except (OSError, RuntimeError) as error:
        raise LabError('UNSAFE_STRATEGY_OUTPUT_ALIAS') from error


def _observe_clock(db, stamp):
    """Durable high-water survives failed batches and process restarts."""
    if not _number(stamp) or stamp <= 0:raise LabError('STRATEGY_CLOCK_INVALID')
    high = _meta(db, 'clock_highwater')
    if high is not None and (not _number(high) or stamp < high-1e-6):
        raise LabError('STRATEGY_CLOCK_REWOUND')
    if high is None or stamp > high:
        if db.in_transaction:raise LabError('CLOCK_OBSERVATION_REQUIRES_CLEAN_TRANSACTION')
        with db:_put(db, 'clock_highwater', stamp)
    return stamp


def _register(db, path, now):
    _observe_clock(db, now)
    identity = _source_info(path)
    old = _meta(db, 'source')
    if old is not None and old != identity:raise LabError('STRATEGY_SOURCE_IDENTITY_CHANGED')
    row = db.execute('SELECT protocol_hash,definition_json,registered_at FROM registrations WHERE version=?',
                     (VERSION,)).fetchone()
    if row:
        if row[0] != PROTOCOL_HASH or row[1] != _json(DEFINITIONS) or not _number(row[2]) or row[2] > now:
            raise LabError('STRATEGY_PROTOCOL_MISMATCH_OR_CLOCK_REWOUND')
        registered = row[2]
    else:
        if db.execute('SELECT 1 FROM registrations LIMIT 1').fetchone():raise LabError('STRATEGY_PROTOCOL_CHANGED')
        db.execute('INSERT INTO registrations VALUES (?,?,?,?)', (VERSION, PROTOCOL_HASH, _json(DEFINITIONS), now))
        registered = now
    _put(db, 'source', identity)
    db.commit()
    return identity, registered


def _readonly(path, budget):
    db = sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=.5)
    try:
        db.execute('PRAGMA query_only=ON')
        db.set_progress_handler(lambda: int(budget.cancelled()), 1000)
        return db
    except BaseException:
        db.close()
        raise


def _sign(value):
    return 'call' if value > 0 else 'put' if value < 0 else None


def strategy_directions(bars, source_key, asset, minute):
    """All inputs are completed bars ordered oldest to newest; no current bar."""
    if not isinstance(bars, list) or len(bars) != 21:raise LabError('TWENTY_ONE_CLOSED_BARS_REQUIRED')
    closes = [row['close'] for row in bars]
    if any(not _number(v) or v <= 0 for row in bars for v in (row['open'], row['high'], row['low'], row['close'])):
        raise LabError('INVALID_OHLC')
    def ema(period):
        result = math.fsum(closes[:period]) / period
        alpha = 2 / (period + 1)
        for close in closes[period:]:result = alpha * close + (1 - alpha) * result
        return result
    changes = [b - a for a, b in zip(closes[-15:], closes[-14:])]
    gain = math.fsum(max(0, value) for value in changes) / 14
    loss = math.fsum(max(0, -value) for value in changes) / 14
    rsi = 50 if gain == loss == 0 else 100 if loss == 0 else 100 - 100 / (1 + gain / loss)
    breakout = 'call' if closes[-1] > max(b['high'] for b in bars[:-1]) else (
        'put' if closes[-1] < min(b['low'] for b in bars[:-1]) else None)
    result = dict(sma3_10=_sign(math.fsum(closes[-3:]) / 3 - math.fsum(closes[-10:]) / 10),
        ema5_20=_sign(ema(5) - ema(20)), donchian20=breakout,
        rsi14='call' if rsi <= 30 else 'put' if rsi >= 70 else None,
        momentum5=_sign(closes[-1] - closes[-6]),
        previous_candle=_sign(bars[-1]['close'] - bars[-1]['open']),
        random_direction='call' if int(_hash([source_key, asset, minute, PROTOCOL_HASH])[-2:], 16) % 2 else 'put')
    return result


def formation(source, asset, created, check=lambda: None, *, live=False, quote_highwater=None):
    """Reconstruct only stream ticks available at formation, with bounded reads."""
    if quote_highwater is not None and (type(quote_highwater) is not int or not 1 <= quote_highwater < 2**63):
        raise LabError('INVALID_FORMATION_QUOTE_SNAPSHOT')
    boundary = int(created // 60) * 60
    if live:
        newest = source.execute("SELECT ts,received FROM quotes WHERE asset=? AND kind='stream' ORDER BY ts DESC LIMIT 1", (asset,)).fetchone()
        if newest and any(_number(value) and value > created+5 for value in newest):
            raise LabError('SOURCE_CLOCK_AHEAD_OF_FORMATION')
    restriction = ' AND rowid<=?' if quote_highwater is not None else ''
    args = (asset, boundary - 1260, created) + ((quote_highwater,) if quote_highwater is not None else ())
    raw = source.execute("SELECT ts,price,kind,received FROM quotes WHERE asset=? AND ts>=? AND ts<=?"
                         + restriction + ' ORDER BY ts LIMIT ?', (*args, MAX_QUOTES + 1)).fetchall()
    check()
    if len(raw) > MAX_QUOTES:raise LabError('FORMATION_QUOTE_RESOURCE_LIMIT')
    ticks = []
    for ts, price, kind, received in raw:
        if kind != 'stream':continue
        if not _number(ts) or not _number(received):raise LabError('INVALID_STREAM_TIME')
        if received > created:continue  # This tick was not observable at formation.
        if not _number(price) or price <= 0 or not ts <= received <= ts + 5:
            raise LabError('INVALID_CAUSAL_STREAM_QUOTE')
        ticks.append((ts, price, received))
    if not ticks:raise LabError('NO_CAUSAL_STREAM_QUOTES')
    entry_ts, entry, entry_received = ticks[-1]
    if not 0 <= created - entry_ts <= 5:raise LabError('ENTRY_STREAM_STALE')
    historical = [q for q in ticks if q[0] < boundary]
    if any(right[0] - left[0] > 10 for left, right in zip(historical, historical[1:])):
        raise LabError('FORMATION_STREAM_GAP')
    groups = defaultdict(list)
    for tick in historical:groups[int(tick[0] // 60) * 60].append(tick)
    bars = []
    for start in range(boundary - 1260, boundary, 60):
        values = groups.get(start, [])
        if not values or values[0][0] > start + 10 or values[-1][0] < start + 50:
            raise LabError('INCOMPLETE_CLOSED_FORMATION_BARS')
        prices = [v[1] for v in values]
        bars.append(dict(minute=start, open=prices[0], high=max(prices), low=min(prices), close=prices[-1],
                         first_ts=values[0][0], last_ts=values[-1][0], max_received=max(v[2] for v in values)))
    payout, reason = _payout(source, asset, created)
    if reason:raise LabError(reason)
    if payout < 92:raise LabError('PAYOUT_BELOW_FROZEN_MINIMUM')
    return dict(bars=bars, entry_ts=entry_ts, entry=entry, entry_received=entry_received, payout=payout)


def _record_window(db, window, now, reason=None):
    attempted, captured = db.execute("SELECT COUNT(*),SUM(reason='CAPTURED') FROM attempts WHERE minute=?", (window['minute'],)).fetchone()
    old = db.execute('SELECT assets_json FROM capture_windows WHERE minute=?', (window['minute'],)).fetchone()
    seen = set(window['assets']) | (set(json.loads(old[0])) if old else set())
    remaining = max(0, len(seen)-attempted)
    reason = reason or ('CAPTURE_WINDOW_CLOSED' if now > window['minute']*60+5 and remaining else 'OBSERVED_WINDOW')
    with db:db.execute('INSERT OR REPLACE INTO capture_windows VALUES (?,?,?,?,?,?,?,?)',
        (window['minute'], window['observed_at'], len(seen), attempted, captured or 0, remaining, reason, _json(sorted(seen))))
    return dict(minute=window['minute'], observed_at=window['observed_at'], available_assets=len(seen),
                attempted_assets=attempted, captured_assets=captured or 0, remaining_assets=remaining, reason=reason)


def _eligible_assets(source, created):
    rows = source.execute('SELECT asset,payout,available,time60,updated,connection_epoch FROM market_assets').fetchall()
    return sorted(row[0] for row in rows if is_currency_pair(row[0]) and row[2] == row[3] == 1
        and all(_number(row[i]) for i in (1, 4, 5)) and 92 <= row[1] <= 100 and 0 <= row[5] <= row[4] <= created)


def capture_one(source, db, asset, created, registered, identity, clock=time.time, check=lambda: None):
    _observe_clock(db, created)
    if not _number(created) or created <= registered:raise LabError('PROTOCOL_NOT_AVAILABLE_BEFORE_FORMATION')
    minute = int(created // 60)
    if not 0 <= created - minute * 60 <= 5:raise LabError('OUTSIDE_CAPTURE_WINDOW')
    source.execute('BEGIN')
    try:
        # received is the collector's frame time, not the database commit time.
        # A buffered frame can be inserted after this snapshot with received <=
        # created. Seal snapshot visibility so replay cannot replace the entry
        # with a tick that this consumer had not seen. Existing-row mutations
        # remain subject to the independent feature/hash comparison below.
        anchor = source.execute('SELECT rowid,* FROM quotes ORDER BY rowid DESC LIMIT 1').fetchone()
        highwater = anchor[0] if anchor else None
        proof = formation(source, asset, created, check, live=True, quote_highwater=highwater)
        market = source.execute('SELECT payout,available,time60,updated,connection_epoch FROM market_assets WHERE asset=?', (asset,)).fetchone()
        if (not market or market[1] != 1 or market[2] != 1 or not _same(market[0], proof['payout'])
                or not all(_number(market[i]) for i in (3, 4)) or not 0 <= market[4] <= market[3] <= created
                or proof['entry_ts'] < market[4]):raise LabError('CATALOGUE_OR_CONNECTION_MISMATCH')
    finally:source.rollback()
    check()
    recorded = _observe_clock(db, clock())
    if not 0 <= recorded - created <= 5:raise LabError('CAPTURE_NOT_TIMELY')
    payload = dict(version=VERSION, protocol_hash=PROTOCOL_HASH, registered_at=registered,
        source_key=identity['source_key'], source_identity=identity['identity'], asset=asset, minute=minute,
        created=created, due=created + 60, recorded_at=recorded, **proof,
        formation_snapshot_version='sqlite_rowid_highwater_v1',
        quote_snapshot=dict(version='sqlite_rowid_highwater_v1', highwater=highwater, anchor_sha256=_hash(anchor)),
        feature_sha256=_hash(proof), directions=strategy_directions(proof['bars'], identity['source_key'], asset, minute))
    packed = _json(payload)
    with db:
        row = db.execute('INSERT OR IGNORE INTO opportunities(asset,minute,created,due,payload_json,payload_sha256) VALUES (?,?,?,?,?,?)',
                         (asset, minute, created, created + 60, packed, _hash(payload)))
        if not row.rowcount:return None
        opportunity_id = row.lastrowid
        db.execute('INSERT INTO evaluations VALUES (?,?,?,?,?)', (opportunity_id, created + 60, 'PENDING', 'WAITING_FOR_SETTLEMENT_WINDOW', recorded))
    # The seal is a separate commit. An unsealed receipt is never eligible evidence.
    committed = _observe_clock(db, clock())
    valid = int(0 <= committed - created <= 5 and committed >= recorded and committed < created + 60)
    with db:
        db.execute('INSERT INTO receipt_commits VALUES (?,?,?,?)',
                   (opportunity_id, committed, valid, 'TIMELY_COMMIT' if valid else 'COMMIT_NOT_TIMELY'))
    return opportunity_id


def validate_receipt(row, identity, registered):
    try:payload = json.loads(row[1])
    except (ValueError, TypeError):raise LabError('INVALID_RECEIPT_JSON') from None
    if not isinstance(payload, dict) or _hash(payload) != row[2]:raise LabError('RECEIPT_HASH_MISMATCH')
    p = payload
    if p.get('version') != VERSION or p.get('protocol_hash') != PROTOCOL_HASH or not _same(p.get('registered_at'), registered):
        raise LabError('RECEIPT_PROTOCOL_MISMATCH')
    if p.get('source_key') != identity['source_key'] or p.get('source_identity') != identity['identity']:
        raise LabError('RECEIPT_SOURCE_MISMATCH')
    if not isinstance(p.get('asset'), str) or not is_currency_pair(p['asset']):raise LabError('RECEIPT_ASSET_INVALID')
    if any(not _number(p.get(k)) for k in ('created', 'due', 'entry_ts', 'entry', 'entry_received', 'payout', 'recorded_at')):
        raise LabError('RECEIPT_NUMERIC_INVALID')
    if (p['created'] <= registered or not _same(p['due'], p['created'] + 60) or p['entry'] <= 0
            or not 0 <= p['created'] - p['entry_ts'] <= 5 or not p['entry_ts'] <= p['entry_received'] <= p['created']
            or not 0 <= p['recorded_at'] - p['created'] <= 5 or not 92 <= p['payout'] <= 100
            or type(p.get('minute')) is not int or p['minute'] != int(p['created'] // 60)
            or not 0 <= p['created'] - p['minute'] * 60 <= 5):raise LabError('RECEIPT_TIME_OR_PAYOUT_INVALID')
    if (not row[3] or not _number(row[4]) or not p['recorded_at'] <= row[4] <= p['created'] + 5
            or row[4] >= p['due']):raise LabError('RECEIPT_COMMIT_NOT_TIMELY')
    if len(row)>5 and (row[5]!=p['asset'] or row[6]!=p['minute'] or not _same(row[7],p['created']) or not _same(row[8],p['due'])):
        raise LabError('RECEIPT_BINDING_MISMATCH')
    if ('quote_snapshot' in p) != ('formation_snapshot_version' in p):
        raise LabError('RECEIPT_QUOTE_SNAPSHOT_INVALID')
    if 'quote_snapshot' in p:
        snapshot = p['quote_snapshot']
        if (not isinstance(snapshot, dict) or set(snapshot) != {'version', 'highwater', 'anchor_sha256'}
                or snapshot['version'] != 'sqlite_rowid_highwater_v1'
                or p['formation_snapshot_version'] != snapshot['version']
                or type(snapshot['highwater']) is not int or not 1 <= snapshot['highwater'] < 2**63):
            raise LabError('RECEIPT_QUOTE_SNAPSHOT_INVALID')
        anchor_hash = snapshot['anchor_sha256']
        if (not isinstance(anchor_hash, str) or len(anchor_hash) != 64
                or any(c not in '0123456789abcdef' for c in anchor_hash)):
            raise LabError('RECEIPT_QUOTE_SNAPSHOT_INVALID')
    expected = strategy_directions(p.get('bars'), identity['source_key'], p['asset'], p['minute'])
    proof = {key: p[key] for key in ('bars', 'entry_ts', 'entry', 'entry_received', 'payout')}
    if p.get('directions') != expected or p.get('feature_sha256') != _hash(proof):raise LabError('STRATEGY_OR_FEATURE_TAMPERED')
    return p


def _formation_diagnostics(payload, proof):
    """Explain an integrity rejection without replacing its sealed evidence."""
    old = {key: payload[key] for key in ('bars', 'entry_ts', 'entry', 'entry_received', 'payout')}
    codes = []
    for key in ('entry_ts', 'entry', 'entry_received', 'payout'):
        if old[key] != proof[key]:
            codes.append({'entry_ts': 'ENTRY_TIMESTAMP_CHANGED', 'entry': 'ENTRY_PRICE_CHANGED',
                          'entry_received': 'ENTRY_RECEIPT_TIME_CHANGED', 'payout': 'PAYOUT_CHANGED'}[key])
    changed_bars = [a['minute'] for a, b in zip(old['bars'], proof['bars']) if a != b]
    if changed_bars:codes.append('CLOSED_BAR_EVIDENCE_CHANGED')
    # Keep the broad reason stable for legacy consumers; subreasons are additive.
    return dict(codes=codes or ['FEATURE_ENCODING_CHANGED'],
                sealed_feature_sha256=payload['feature_sha256'], replay_feature_sha256=_hash(proof),
                changed_bar_minutes=changed_bars,
                quote_snapshot_version=payload.get('quote_snapshot', {}).get('version', 'legacy_received_time_only'))


def settle_one(source, db, opportunity_id, identity, registered, now, check=lambda: None):
    _observe_clock(db, now)
    row = db.execute('SELECT o.id,o.payload_json,o.payload_sha256,c.valid,c.committed_at,o.asset,o.minute,o.created,o.due FROM opportunities o '
                     'LEFT JOIN receipt_commits c ON c.opportunity_id=o.id WHERE o.id=?', (opportunity_id,)).fetchone()
    if row is None:raise LabError('RECEIPT_MISSING')
    prior = db.execute('SELECT status FROM evaluations WHERE opportunity_id=?', (opportunity_id,)).fetchone()
    if prior and prior[0] != 'PENDING':return prior[0]
    reason = diagnostics = None
    try:
        p = validate_receipt(row, identity, registered)
        if now < p['due'] + 7:return 'PENDING'
        source.execute('BEGIN')
        try:
            snapshot = p.get('quote_snapshot', {})
            if snapshot:
                anchor = source.execute('SELECT rowid,* FROM quotes WHERE rowid=?', (snapshot['highwater'],)).fetchone()
                if anchor is None or _hash(anchor) != snapshot['anchor_sha256']:
                    raise LabError('SOURCE_QUOTE_SNAPSHOT_ANCHOR_CHANGED')
            proof = formation(source, p['asset'], p['created'], check, quote_highwater=snapshot.get('highwater'))
            if p['feature_sha256'] != _hash(proof):
                raise LabError('SOURCE_FORMATION_CHANGED', _formation_diagnostics(p, proof))
            tick = source.execute("SELECT ts,price,received FROM quotes WHERE asset=? AND kind='stream' AND ts>=? AND ts<=? ORDER BY ts LIMIT 1",
                                  (p['asset'], p['due'], p['due'] + 5)).fetchone()
            check()
            if tick is None:raise LabError('SETTLEMENT_MISSING')
            ts, price, received = tick
            if not all(_number(v) for v in tick) or price <= 0 or not ts <= received <= min(now, p['due'] + 5):
                raise LabError('INVALID_FIRST_SETTLEMENT')
        finally:source.rollback()
    except (LabError, KeyError, TypeError, ValueError, OverflowError) as error:
        reason = str(error) if isinstance(error, LabError) else 'RECEIPT_OR_FORMATION_INVALID'
        diagnostics = error.diagnostics if isinstance(error, LabError) else None
    if reason:
        with db:
            db.execute("UPDATE evaluations SET status='REJECTED',reason=?,evaluated_at=? WHERE opportunity_id=? AND status='PENDING'", (reason, now, opportunity_id))
            if diagnostics:
                db.executemany('INSERT INTO formation_diagnostics VALUES (?,?,?)',
                               [(opportunity_id, code, _json(diagnostics)) for code in diagnostics['codes']])
        return 'REJECTED'
    delta = price - p['entry']
    evidence = dict(protocol_hash=PROTOCOL_HASH, payload_sha256=row[2], exit_ts=ts, exit_price=price,
                    exit_received=received, entry=p['entry'], payout=p['payout'], independent_source_recheck=True)
    with db:
        db.execute('INSERT OR IGNORE INTO outcomes VALUES (?,?,?,?,?)', (opportunity_id, ts, price, received, _json(evidence)))
        for name, direction in p['directions'].items():
            outcome = 'ABSTAIN' if direction is None else 'TIE' if delta == 0 else ('WIN' if (delta > 0) == (direction == 'call') else 'LOSS')
            value = p['payout'] / 100 if outcome == 'WIN' else -1.0 if outcome == 'LOSS' else 0.0
            db.execute('INSERT OR IGNORE INTO strategy_returns VALUES (?,?,?,?,?,?,?,?,?)',
                       (opportunity_id, name, p['asset'], p['created'], p['due'], p['payout'], direction, outcome, value))
        db.execute("UPDATE evaluations SET status='RESOLVED',reason='FIRST_STREAM_SETTLEMENT_VERIFIED',evaluated_at=? WHERE opportunity_id=? AND status='PENDING'", (now, opportunity_id))
    return 'RESOLVED'


def _summary(db, name, since, now, check):
    args = (name, since, now)
    row = db.execute('''SELECT COUNT(*),SUM(direction IS NOT NULL),SUM(outcome='WIN'),SUM(outcome='LOSS'),
        SUM(outcome='TIE'),SUM(unit_return),SUM(MAX(0,unit_return)),SUM(MAX(0,-unit_return)),MIN(payout),MAX(payout),
        COUNT(DISTINCT CAST(created/60 AS INTEGER)),COUNT(DISTINCT CAST(created/3600 AS INTEGER)),
        COUNT(DISTINCT CAST(created/86400 AS INTEGER))
        FROM strategy_returns WHERE strategy=? AND created>=? AND created<=?''', args).fetchone()
    n, trades, wins, losses, ties, net, gross_win, gross_loss, minimum, maximum, minutes, hours, days = row
    trades, wins, losses, ties, net, gross_win, gross_loss = (v or 0 for v in (trades, wins, losses, ties, net, gross_win, gross_loss))
    equity = peak = drawdown = 0.0
    curve = []
    for due, value in db.execute('SELECT due,SUM(unit_return) FROM strategy_returns WHERE strategy=? AND created>=? AND created<=? GROUP BY due ORDER BY due', args):
        check();equity += value;peak = max(peak, equity);drawdown = max(drawdown, peak - equity)
        curve.append(dict(due=due,cumulative_units=equity,drawdown_units=peak-equity))
    full_points = len(curve)
    if len(curve)>300:
        indices = sorted({round(i*(len(curve)-1)/299) for i in range(300)})
        curve = [curve[i] for i in indices]
    return dict(n_opportunities=n, n_trades=trades, abstentions=n-trades, wins=wins, losses=losses, ties=ties,
        coverage=trades/n if n else None, net_unit_return=net, unit_ev=net/trades if trades else None,
        opportunity_unit_ev=net/n if n else None, profit_factor=gross_win/gross_loss if gross_loss else None,
        max_drawdown_units_by_due=drawdown if n else None, min_payout=minimum, max_payout=maximum,
        formation_minutes=minutes, formation_hours=hours, formation_days=days,
        temporal_group_scope='UTC_formation_buckets;not_independent_samples',
        equity_curve=curve, curve_full_points=full_points, curve_display_cap=300,
        account_profit=False, eligible_for_live=False)


def _check_common_cohort(db, since, now):
    placeholders = ','.join('?' for _ in ALL_RULES)
    bad = db.execute('SELECT opportunity_id FROM strategy_returns WHERE created>=? AND created<=? '
        'GROUP BY opportunity_id HAVING COUNT(*)!=? OR SUM(strategy IN ('+placeholders+'))!=? '
        'OR MIN(created)!=MAX(created) OR MIN(due)!=MAX(due) OR MIN(payout)!=MAX(payout) '
        'OR MIN(asset)!=MAX(asset) LIMIT 1', (since, now, len(ALL_RULES), *ALL_RULES, len(ALL_RULES))).fetchone()
    if bad:raise LabError('COMPARISON_COHORT_KEY_OR_BINDING_MISMATCH')


def build_metrics(db, now, check=lambda: None):
    check();_check_common_cohort(db, now-604800, now);check()
    coverage = dict(db.execute('SELECT status,COUNT(*) FROM evaluations GROUP BY status').fetchall())
    reasons = dict(db.execute("SELECT reason,COUNT(*) FROM evaluations WHERE status!='RESOLVED' GROUP BY reason").fetchall())
    attempts = dict(db.execute('SELECT reason,COUNT(*) FROM attempts GROUP BY reason').fetchall())
    diagnostics = dict(db.execute('SELECT code,COUNT(*) FROM formation_diagnostics GROUP BY code').fetchall())
    undiagnosed = db.execute("SELECT COUNT(*) FROM evaluations e WHERE reason='SOURCE_FORMATION_CHANGED' "
        'AND NOT EXISTS (SELECT 1 FROM formation_diagnostics d WHERE d.opportunity_id=e.opportunity_id)').fetchone()[0]
    result = dict(version=VERSION, protocol_hash=PROTOCOL_HASH, as_of=now, account_profit=False,
        eligible_for_live=False, selection_or_fitting=False, strategy_count=5, benchmark_count=2,
        comparison_scope='same_sealed_uniform_asset_minute_opportunities;abstention_zero_per_opportunity',
        coverage=dict(total=sum(coverage.values()), status_counts=coverage, reasons=reasons),
        capture_attempt_reasons=attempts, windows={}, independence_claim=False,
        formation_rejection_diagnostics=diagnostics, legacy_formation_rejections_without_diagnostics=undiagnosed,
        additional_costs='unknown_not_subtracted', drawdown_scope='unit_per_trade;simultaneous_due_grouped;no_capital_or_overlap_limits',
        capture_scope='valid_stream_opportunities_actually_captured;resource_and_time_skips_are_not_hidden')
    identity = _meta(db, 'source')
    if identity is not None:
        result.update(source_key=identity['source_key'],
                      source_identity=dict(path=identity['path'], **identity['identity']))
    for window, seconds in (('24h', 86400), ('7d', 604800)):
        rows = {}
        for name in ALL_RULES:
            check();rows[name] = _summary(db, name, now-seconds, now, check)
        if len({r['n_opportunities'] for r in rows.values()}) != 1:raise LabError('COMPARISON_COHORT_MISMATCH')
        result['windows'][window] = rows
    result['strategies'] = {key:result['windows']['7d'][key] for key in STRATEGIES}
    result['benchmarks'] = {key:result['windows']['7d'][key] for key in BENCHMARKS}
    last_window = db.execute('SELECT minute,observed_at,available_assets,attempted_assets,captured_assets,remaining_assets,reason FROM capture_windows ORDER BY minute DESC LIMIT 1').fetchone()
    result['last_capture_window'] = dict(zip(('minute','observed_at','available_assets','attempted_assets','captured_assets','remaining_assets','reason'),last_window)) if last_window else None
    result['capture_windows_with_skips'] = db.execute('SELECT COUNT(*) FROM capture_windows WHERE captured_assets<available_assets').fetchone()[0]
    counts = db.execute('SELECT COALESCE(SUM(available_assets),0),COALESCE(SUM(attempted_assets),0),COALESCE(SUM(captured_assets),0),COALESCE(SUM(remaining_assets),0) FROM capture_windows').fetchone()
    result['capture_coverage'] = dict(observed_eligible_asset_minutes=counts[0],attempted_asset_minutes=counts[1],captured_asset_minutes=counts[2],unattempted_asset_minutes=counts[3],captured_fraction=counts[2]/counts[0] if counts[0] else None,scope='union_of_eligible_assets_actually_seen_during_observed_capture_windows;not_entire_market_universe')
    return result


def render_report(status, metrics):
    fmt = lambda value: 'н/д' if value is None else f'{value:.5f}'
    lines = ['# Сравнение пяти зафиксированных стратегий', '',
        'Состояние: ' + status['state'] + '. Только PAPER, торговые заявки и Telegram не используются.',
        'Правила зарегистрированы до возможностей, прогнозы сохранены до исхода.',
        'Все стратегии получают одинаковые цену, время и выплату. Пропуск стратегии — нулевой результат на той же возможности.',
        'Базисы предыдущей свечи и случайного направления не входят в число пяти стратегий.', '',
        '| Стратегия / базис, 7 дней | Возможности | Сделки | Пропуски | WIN / LOSS / TIE | EV сделки | EV возможности | PF | Макс. просадка, ед. |',
        '|---|---:|---:|---:|---|---:|---:|---:|---:|']
    for name in ALL_RULES:
        row = metrics['windows']['7d'][name]
        lines.append(f"| {name} | {row['n_opportunities']} | {row['n_trades']} | {row['abstentions']} | "
                     f"{row['wins']} / {row['losses']} / {row['ties']} | {fmt(row['unit_ev'])} | "
                     f"{fmt(row['opportunity_unit_ev'])} | {fmt(row['profit_factor'])} | {fmt(row['max_drawdown_units_by_due'])} |")
    exposure = metrics['windows']['7d'][STRATEGIES[0]]
    lines += ['', f"Временной охват общей выборки: {exposure['formation_minutes']} минутных групп, "
              f"{exposure['formation_hours']} часовых групп, {exposure['formation_days']} UTC-дней.",
              'Это группы времени формирования, не оценка числа независимых наблюдений.',
              'Причины исключений: ' + _json(metrics['coverage']['reasons']),
              'Уточнения изменений источника (одна запись может иметь несколько): ' + _json(metrics['formation_rejection_diagnostics']),
              'Прежние отклонения без уточнения сохранены: ' + str(metrics['legacy_formation_rejections_without_diagnostics']),
              'Новые квитанции фиксируют rowid-снимок видимых котировок и его якорь. '
              'Время приёма сетевого кадра не означает, что он уже был записан в базу.',
              'Позже записанные кадры не заменяют зафиксированный вход; изменения существующих строк отклоняются. '
              'Прежние квитанции проверяются прежним строгим пересчётом, старые исходы не меняются.']
    lines += ['', 'Доходность условная: единица на каждую сделку; ничья и пропуск дают 0. Это не деньги или просадка счёта.',
        'Паузы источника, неполные бары и превышение бюджета исключаются с причинами. Когорта не объявляется всем рынком.',
        'Дополнительные издержки неизвестны. Стратегия-победитель автоматически не выбирается, параметры не оптимизируются.',
        'Полные определения и хеш регистрации: lab.sqlite3 / registrations. После смены правил нужен отдельный эксперимент.']
    return '\n'.join(lines) + '\n'


def run_cycle(folder, *, now=None, budget_seconds=5, batch_size=128, clock=None):
    clock = time.time if clock is None else clock
    now = clock() if now is None else now
    if not _number(now) or now <= 0:raise ValueError('Positive finite now required')
    if not _number(budget_seconds) or not 0 < budget_seconds <= 30:raise ValueError('Budget must be in (0,30]')
    if type(batch_size) is not int or not 1 <= batch_size <= 512:raise ValueError('Batch must be 1..512')
    folder = Path(folder).resolve();state = _state_path(folder);state.mkdir(parents=True, exist_ok=True)
    status = dict(version=VERSION, mode='FROZEN_PROSPECTIVE_STRATEGY_COMPARISON', state='starting', running=True,
        at_utc=datetime.fromtimestamp(now, timezone.utc).isoformat(), evaluated_at=now, source_read_only=True,
        orders=0, trading_enabled=False, eligible_for_live=False, strategy_count=5, protocol_hash=PROTOCOL_HASH,
        reason_codes=[])
    lock = InstanceLock(state/'cycle.lock')
    if not lock.acquire():return dict(status, state='busy', reason_codes=['STRATEGY_CYCLE_ALREADY_RUNNING'])
    budget = Budget(state/STOP, budget_seconds);db = source = None
    window = None
    try:
        budget.check()
        path = folder/'analysis.sqlite3'
        if not path.is_file():status.update(state='waiting', reason_codes=['SOURCE_NOT_AVAILABLE']);return status
        _state_path(folder)
        db = sqlite3.connect(state/'lab.sqlite3', timeout=.5)
        db.execute('PRAGMA journal_mode=WAL');db.execute('PRAGMA synchronous=FULL');_schema(db)
        identity, registered = _register(db, path, now)
        status.update(registered_at=registered, source_key=identity['source_key'],
                      source_identity=dict(path=identity['path'], **identity['identity']))
        source = _readonly(path, budget)
        db.set_progress_handler(lambda: int(budget.cancelled()), 1000)
        # Captures have a narrow causal window; settling cannot consume it first.
        created = _observe_clock(db, clock());minute = int(created//60)
        attempted = captured = 0
        if 0 <= created-minute*60 <= 5:
            assets = _eligible_assets(source, created)
            window = dict(minute=minute,observed_at=created,available_assets=len(assets),assets=assets)
            status['eligible_assets_seen'] = len(assets)
            offset = _meta(db, 'rotation', 0) % max(1, len(assets))
            ordered = assets[offset:] + assets[:offset]
            for asset in ordered:
                budget.check();created = _observe_clock(db, clock())
                if db.execute('SELECT 1 FROM attempts WHERE minute=? AND asset=?', (minute, asset)).fetchone():continue
                if int(created//60) != minute or created-minute*60 > 5:break
                reason = 'CAPTURED'
                try:
                    opportunity_id = capture_one(source, db, asset, created, registered, identity, clock, budget.check)
                    captured += int(opportunity_id is not None)
                except LabError as error:reason = str(error)
                with db:db.execute('INSERT OR IGNORE INTO attempts VALUES (?,?,?,?)', (minute, asset, reason, created))
                attempted += 1
            with db:_put(db, 'rotation', offset+max(1, attempted))
        else:status['capture_window']='waiting_for_next_minute'
        if window is not None:status['last_capture_window'] = _record_window(db, window, _observe_clock(db, clock()), budget.reason)
        counts = Counter()
        settlement_asof = _observe_clock(db, clock())
        pending = db.execute("SELECT opportunity_id FROM evaluations WHERE status='PENDING' AND due+7<=? ORDER BY due,opportunity_id LIMIT ?", (settlement_asof, batch_size)).fetchall()
        for (opportunity_id,) in pending:
            budget.check()
            observed = _observe_clock(db, clock())
            counts[settle_one(source, db, opportunity_id, identity, registered, observed, budget.check)] += 1
        evaluated_at = _observe_clock(db, clock())
        status.update(evaluated_at=evaluated_at, at_utc=datetime.fromtimestamp(evaluated_at, timezone.utc).isoformat())
        last_metrics = _meta(db, 'last_metrics', 0)
        if evaluated_at-last_metrics >= 20 or not (state/'metrics.json').exists():
            metrics = build_metrics(db, evaluated_at, budget.check)
            atomic_json(state/'metrics.json', metrics)
            status.update(state='ready', captured_this_cycle=captured, attempted_this_cycle=attempted,
                          settled_this_cycle=dict(counts), coverage=metrics['coverage'])
            _atomic_write(state/'report.md', render_report(status, metrics))
            with db:_put(db, 'last_metrics', evaluated_at)
        else:
            status.update(state='collecting', captured_this_cycle=captured, attempted_this_cycle=attempted,
                          settled_this_cycle=dict(counts))
    except Cancelled as error:status.update(state='stopped' if 'STOP' in str(error) else 'partial', reason_codes=[str(error)])
    except sqlite3.Error:
        if budget.cancelled():status.update(state='partial', reason_codes=[budget.reason])
        else:status.update(state='unavailable', reason_codes=['STRATEGY_DATABASE_UNAVAILABLE'])
    except (LabError, OSError, ValueError, TypeError, KeyError, OverflowError) as error:
        status.update(state='unavailable', reason_codes=[str(error) if isinstance(error, LabError) else 'STRATEGY_DATA_UNAVAILABLE'])
    finally:
        if source is not None:source.close()
        if db is not None:
            # Bookkeeping is bounded to one indexed minute. It must survive a
            # cancelled source read so resource-skipped assets remain visible.
            db.set_progress_handler(None,0)
            try:
                if db.in_transaction:db.rollback()
                if window is not None:
                    status['last_capture_window'] = _record_window(db, window, _observe_clock(db, clock()), budget.reason)
            except (sqlite3.Error,LabError,ValueError,TypeError,KeyError,StopIteration) as error:
                status['capture_accounting']='unavailable'
                if isinstance(error, LabError) and str(error).startswith('STRATEGY_CLOCK_'):
                    status.update(state='unavailable', reason_codes=[str(error)])
                elif status['state'] in ('ready','collecting'):
                    status.update(state='partial', reason_codes=['CAPTURE_ACCOUNTING_UNAVAILABLE'])
            finally:db.close()
        status['elapsed_seconds'] = max(0, budget_seconds-(budget.deadline-time.monotonic()))
        try:
            _state_path(folder)
            atomic_json(state/'status.json', status)
        finally:lock.close()
    return status


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--folder', type=Path, required=True)
    parser.add_argument('--deadline', type=float)
    parser.add_argument('--budget-seconds', type=float, default=5)
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--stop', action='store_true')
    args = parser.parse_args(argv)
    state = _state_path(args.folder.resolve());state.mkdir(parents=True, exist_ok=True)
    if args.stop:(state/STOP).touch();return 0
    now = time.time()
    deadline = args.deadline if args.deadline is not None else now+43200
    if not _number(deadline) or not now < deadline <= now+43200:
        parser.error('A future deadline within twelve hours is required')
    lock = InstanceLock(state/'worker.lock')
    if not lock.acquire():return 0
    try:
        (state/STOP).unlink(missing_ok=True)
        while time.time() < deadline and not (state/STOP).exists():
            run_cycle(args.folder, budget_seconds=args.budget_seconds)
            if args.once:break
            until = min(deadline, time.time()+.5)
            while time.time() < until and not (state/STOP).exists():time.sleep(.1)
    finally:lock.close()
    return 0


if __name__ == '__main__':raise SystemExit(main())
