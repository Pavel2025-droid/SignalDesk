"""Read-only detection of absolute price moves in one-minute bars.

A spike describes the bar's high-low range, including wicks. It does not imply
a reversal, a trading direction, or any estimated probability of a pullback.
"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
import sqlite3


MARKERS = {'up': '🟢🟢🟢', 'down': '🔴🔴🔴', 'mixed': '⚠️'}


def _decimal(value):
    if isinstance(value, bool):
        return None
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return number if number.is_finite() else None


def detect_spike(source_db, asset, created, *, threshold=0.200) -> dict | None:
    """Return a spike in the minute immediately before ``created``, if valid.

    ``threshold`` is in absolute price units; the high-low range must be
    strictly greater. Decimal arithmetic prevents a range of exactly 0.200
    becoming a spike through binary floating-point subtraction. At least two
    observations must span the first ten and last ten seconds of the minute.
    Only SELECT is used, and absent or older collector schemas yield ``None``.
    """
    created_value, limit = _decimal(created), _decimal(threshold)
    if (not isinstance(asset, str) or not asset or created_value is None
            or created_value <= 0 or limit is None or limit <= 0):
        return None
    try:
        minute = int(created_value // 60) * 60 - 60
        row = source_db.execute(
            'SELECT minute,o,h,l,c,first_ts,last_ts,n FROM bars WHERE asset=? AND minute=?',
            (asset, minute),
        ).fetchone()
    except (sqlite3.Error, InvalidOperation, OverflowError):
        return None
    if row is None:
        return None

    values = [_decimal(value) for value in row]
    if any(value is None for value in values):
        return None
    bar_minute, opened, high, low, closed, first, last, count = values
    if (bar_minute != minute or any(value <= 0 for value in (opened, high, low, closed))
            or not low <= opened <= high or not low <= closed <= high
            or count < 2 or count != count.to_integral_value()
            or not minute <= first <= last < minute + 60
            or first > minute + 10 or last < minute + 50):
        return None

    price_range = high - low
    if price_range <= limit:
        return None
    body = closed - opened
    direction = 'up' if body > 0 else 'down' if body < 0 else 'mixed'
    return {
        'minute': minute,
        'range': float(price_range),
        'body': float(body),
        'direction': direction,
        'threshold': float(limit),
        'marker': MARKERS[direction],
    }


def detect_live_spike(source_db, asset, now, *, threshold=0.200) -> dict | None:
    """Describe a spike in the current, forming minute while its stream is fresh.

    Unlike closed-bar detection, this can report the move as soon as two
    observations establish it. Both the latest bar observation and the latest
    current-minute stream quote must be at most five seconds old. A fresh
    history download alone cannot qualify an asset for a live alert.
    """
    observed, limit = _decimal(now), _decimal(threshold)
    if (not isinstance(asset, str) or not asset or observed is None
            or observed <= 0 or limit is None or limit <= 0):
        return None
    try:
        minute = int(observed // 60) * 60
        row = source_db.execute(
            'SELECT minute,o,h,l,c,first_ts,last_ts,n FROM bars WHERE asset=? AND minute=?',
            (asset, minute),
        ).fetchone()
        stream = source_db.execute(
            "SELECT ts,received FROM quotes WHERE asset=? AND kind='stream' ORDER BY ts DESC LIMIT 1",
            (asset,),
        ).fetchone()
    except (sqlite3.Error, InvalidOperation, OverflowError):
        return None
    if row is None or stream is None:
        return None

    values = [_decimal(value) for value in row]
    stream_values = [_decimal(value) for value in stream]
    if any(value is None for value in values + stream_values):
        return None
    bar_minute, opened, high, low, closed, first, last, count = values
    stream_ts, received = stream_values
    if (bar_minute != minute or any(value <= 0 for value in (opened, high, low, closed))
            or not low <= opened <= high or not low <= closed <= high
            or count < 2 or count != count.to_integral_value()
            or not minute <= first <= last <= observed < minute + 60
            or not 0 <= observed - last <= 5
            or not minute <= stream_ts <= observed
            or not 0 <= observed - stream_ts <= 5
            or not 0 <= observed - received <= 5):
        return None

    price_range = high - low
    if price_range <= limit:
        return None
    body = closed - opened
    direction = 'up' if body > 0 else 'down' if body < 0 else 'mixed'
    return {
        'minute': minute,
        'range': float(price_range),
        'body': float(body),
        'direction': direction,
        'threshold': float(limit),
        'marker': MARKERS[direction],
        'forming': True,
    }
