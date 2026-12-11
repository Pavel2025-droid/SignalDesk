"""Watch the gap between the source clock and this machine's clock.

The feed normalizes the source timestamps with a fixed offset (see
``live.SOURCE_TIME_OFFSET``). That constant was measured once. If the source
changes its encoding or the local clock drifts, every causal check that compares
quote time with receive time silently degrades. This module measures the gap
from the quotes already stored: ``received - ts`` for stream rows. A healthy
feed shows a small positive lag. A negative lag means the source claims a
quote from the future; a large lag means a stale feed or a skewed local clock.
"""
from __future__ import annotations

import math
import sqlite3
from statistics import median

WINDOW_SECONDS = 600
MIN_SAMPLES = 20
SCAN_ROWS = 20000          # bounds the rowid scan; quotes has no index on time
MAX_MEDIAN_LAG = 5.0       # matches MODEL_PARAMETERS['max_receive_lag']
MIN_MEDIAN_LAG = -1.0
POLL_SECONDS = 300

EVENT_CODES = dict(SOURCE_AHEAD='CLOCK_SOURCE_AHEAD', HIGH_LAG='CLOCK_HIGH_LAG', OK='CLOCK_OK')


def _percentile(sorted_values, fraction):
    index = min(len(sorted_values) - 1, max(0, math.ceil(fraction * len(sorted_values)) - 1))
    return sorted_values[index]


def measure(db, now, window=WINDOW_SECONDS, min_samples=MIN_SAMPLES):
    """Return lag statistics and a status for recent stream quotes."""
    result = dict(status='NO_DATA', n=0, median=None, p95=None, minimum=None, maximum=None)
    try:
        rows = db.execute('''SELECT received-ts FROM quotes
            WHERE kind='stream' AND received IS NOT NULL AND received>=? AND received<=?
              AND rowid>(SELECT COALESCE(MAX(rowid),0)-? FROM quotes)''',
                          (now - window, now, SCAN_ROWS)).fetchall()
    except sqlite3.OperationalError:
        return result
    lags = sorted(value for (value,) in rows
                  if type(value) in (int, float) and math.isfinite(value))
    if not lags:
        return result
    result.update(n=len(lags), median=median(lags), p95=_percentile(lags, 0.95),
                  minimum=lags[0], maximum=lags[-1])
    if len(lags) < min_samples:
        result['status'] = 'INSUFFICIENT'
    elif result['median'] < MIN_MEDIAN_LAG:
        result['status'] = 'SOURCE_AHEAD'
    elif result['median'] > MAX_MEDIAN_LAG:
        result['status'] = 'HIGH_LAG'
    else:
        result['status'] = 'OK'
    return result


class ClockMonitor:
    """Poll at most every ``interval`` seconds and report only status changes."""

    def __init__(self, interval=POLL_SECONDS, *, window=WINDOW_SECONDS, min_samples=MIN_SAMPLES):
        self.interval = interval
        self.window = window
        self.min_samples = min_samples
        self._last_poll = None
        self.status = None
        self.last = None

    def poll(self, db, now, record):
        """Measure when due; call ``record(code)`` with a fixed code on a change."""
        # A backwards wall-clock correction must not suppress the monitor for
        # the size of the jump. Re-measure immediately against the new clock.
        if self._last_poll is not None and 0 <= now - self._last_poll < self.interval:
            return None
        self._last_poll = now
        self.last = measure(db, now, self.window, self.min_samples)
        status = self.last['status']
        if status in ('NO_DATA', 'INSUFFICIENT'):
            return self.last
        if status != self.status and (status != 'OK' or self.status is not None):
            record(EVENT_CODES[status])
        self.status = status
        return self.last
