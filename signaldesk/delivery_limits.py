"""Durable per-pair forecast limits and a separate urgent forecast allowance.

Reservations are immutable: an interrupted, rejected or ambiguous HTTP attempt
still uses its pair's request minute. Asset identity is independent of the source
database. Callers must reserve on a connection without an open transaction, then
perform their final clock and signal checks before making the HTTP request.
"""
from contextlib import contextmanager
import math
import re


_ASSET = re.compile(r'[A-Za-z0-9_./#-]{1,64}')


def _minute(now):
    if type(now) not in (int, float) or not math.isfinite(now) or now < 0:
        raise ValueError('A finite nonnegative request time is required.')
    return int(now // 60)


def _asset(asset):
    if not isinstance(asset, str) or _ASSET.fullmatch(asset) is None:
        raise ValueError('A valid asset identifier is required.')
    return asset


def _batch(batch_key):
    if not isinstance(batch_key, str) or not batch_key:
        raise ValueError('A nonempty batch key is required.')
    return batch_key


class MultiPairLimiter:
    """Use one forecast per pair/minute and at most one urgent pair per minute."""

    def __init__(self, state_db):
        self.db = state_db
        if self.db.in_transaction:
            raise ValueError('Finish the existing transaction before opening the limiter.')
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS pair_forecast_minutes(
                minute INTEGER NOT NULL,asset TEXT NOT NULL,batch TEXT NOT NULL,
                claimed REAL NOT NULL,PRIMARY KEY(minute,asset));
            CREATE TABLE IF NOT EXISTS urgent_forecast_minutes(
                minute INTEGER PRIMARY KEY,asset TEXT NOT NULL,bar_minute INTEGER NOT NULL,
                batch TEXT NOT NULL,claimed REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS urgent_forecast_bars(
                asset TEXT NOT NULL,bar_minute INTEGER NOT NULL,batch TEXT NOT NULL,
                claimed REAL NOT NULL,PRIMARY KEY(asset,bar_minute));
        ''')

    @contextmanager
    def _transaction(self):
        if self.db.in_transaction:
            raise ValueError('Finish the existing transaction before reserving a forecast.')
        self.db.execute('BEGIN IMMEDIATE')
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def reserve_pairs(self, batch_key, assets, now):
        """Return unique assets whose request minute was newly reserved.

        Existing claims are skipped, including another claim with the same batch
        key. All new claims commit together before this method returns.
        """
        batch_key, minute = _batch(batch_key), _minute(now)
        if isinstance(assets, (str, bytes)):
            raise ValueError('Assets must be an iterable of asset identifiers.')
        assets = list(dict.fromkeys(_asset(asset) for asset in assets))
        if not assets:
            return []
        reserved = []
        with self._transaction():
            for asset in assets:
                row = self.db.execute('INSERT OR IGNORE INTO pair_forecast_minutes VALUES (?,?,?,?)',
                                      (minute, asset, batch_key, now))
                if row.rowcount:
                    reserved.append(asset)
        return reserved

    def reserve_urgent(self, batch_key, asset, bar_minute, now, *, forming=False):
        """Reserve pair/minute, urgent/minute and asset/closed-bar together.

        A conflict in any allowance leaves every other allowance untouched, so a
        duplicate ordinary pair or already reported bar cannot spend the urgent
        quota that another outside pair could use.
        """
        batch_key, asset, minute = _batch(batch_key), _asset(asset), _minute(now)
        if (type(forming) is not bool or type(bar_minute) is not int or bar_minute < 0 or bar_minute % 60
                or bar_minute > minute * 60 or (bar_minute == minute*60 and not forming)):
            raise ValueError('A prior closed minute in aligned epoch seconds is required.')
        reserved = False
        with self._transaction():
            blocked = self.db.execute('''SELECT
                EXISTS(SELECT 1 FROM pair_forecast_minutes WHERE minute=? AND asset=?) OR
                EXISTS(SELECT 1 FROM urgent_forecast_minutes WHERE minute=?) OR
                EXISTS(SELECT 1 FROM urgent_forecast_bars WHERE asset=? AND bar_minute=?)''',
                (minute, asset, minute, asset, bar_minute)).fetchone()[0]
            if not blocked:
                self.db.execute('INSERT INTO pair_forecast_minutes VALUES (?,?,?,?)',
                                (minute, asset, batch_key, now))
                self.db.execute('INSERT INTO urgent_forecast_minutes VALUES (?,?,?,?,?)',
                                (minute, asset, bar_minute, batch_key, now))
                self.db.execute('INSERT INTO urgent_forecast_bars VALUES (?,?,?,?)',
                                (asset, bar_minute, batch_key, now))
                reserved = True
        return reserved
