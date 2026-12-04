"""Small, deterministic chart helpers; input is one selected quote source."""
from dataclasses import dataclass
import math
from statistics import mean


@dataclass(frozen=True)
class Candle:
    ts: int
    open: float
    high: float
    low: float
    close: float
    observations: int


def aggregate_candles(rows, interval=60):
    """Aggregate (Unix UTC timestamp, price) observations into real OHLC bins.

    Empty periods are left empty. No artificial prices or candles are inserted.
    Sorting makes opens and closes chronological even for an unordered input.
    """
    if isinstance(interval, bool) or not isinstance(interval, int) or interval <= 0:
        raise ValueError('Candle interval must be a positive integer')
    ordered = []
    for ts, price in rows:
        if isinstance(ts, bool) or not isinstance(ts, int):
            raise ValueError('Quote timestamp must be integer Unix seconds')
        if isinstance(price, bool) or not math.isfinite(price) or price <= 0:
            raise ValueError('Quote price must be finite and positive')
        ordered.append((ts, price))
    ordered.sort(key=lambda row: row[0])
    grouped = []
    for ts, price in ordered:
        bucket = ts // interval * interval
        if not grouped or grouped[-1].ts != bucket:
            grouped.append(Candle(bucket, price, price, price, price, 1))
        else:
            previous = grouped[-1]
            grouped[-1] = Candle(
                bucket, previous.open, max(previous.high, price),
                min(previous.low, price), price, previous.observations + 1,
            )
    return grouped


def close_average(candles, period=10):
    """Return (index, SMA) points only after a complete close-price window."""
    if isinstance(period, bool) or not isinstance(period, int) or period <= 0:
        raise ValueError('Average period must be a positive integer')
    return [
        (index, mean(c.close for c in candles[index-period+1:index+1]))
        for index in range(period - 1, len(candles))
    ]
