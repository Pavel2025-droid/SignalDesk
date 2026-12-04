"""Predictable subscription priority and receive waits for an idle socket.

Receiving no frames must not stretch the outgoing queue to one action per
quarter second. These helpers do not change heartbeat or quote-quality rules.
"""
from __future__ import annotations

import math

from .signal_selection import is_currency_pair


ACTION_INTERVAL = 0.03
MIN_RECEIVE_TIMEOUT = 0.001
PRIORITY_PAIRS = ('EURUSD_otc','GBPUSD_otc','USDJPY_otc','EURUSD','GBPUSD','USDJPY')
_PRIORITY = {symbol:index for index,symbol in enumerate(PRIORITY_PAIRS)}


def prioritize_subscriptions(symbols):
    """Return unique native symbols: active priority pairs, currencies, others.

    Only supplied symbols are returned, so unavailable priority pairs are never
    subscribed implicitly. Sorting is deterministic for sets and generators;
    broker symbol spelling is preserved.
    """
    if isinstance(symbols,(str,bytes)) or symbols is None:
        raise ValueError('An iterable of native symbol strings is required')
    try:
        iterator=iter(symbols)
    except TypeError:
        raise ValueError('An iterable of native symbol strings is required') from None
    unique = set()
    for symbol in iterator:
        if not isinstance(symbol,str) or not symbol or not symbol.strip():
            raise ValueError('Every native symbol must be a nonempty string')
        unique.add(symbol)
    def key(symbol):
        if symbol in _PRIORITY:
            return (0,_PRIORITY[symbol],symbol)
        return (1 if is_currency_pair(symbol) else 2,symbol.casefold(),symbol)
    return sorted(unique,key=key)


def receive_timeout(now,next_action,pending,default=0.25):
    """Wait no later than the next outgoing action when a queue is pending.

    Clock readings are arbitrary finite monotonic values; negative reference
    points are valid. A tiny floor prevents a zero-timeout busy loop when an
    action is already due. With no pending action the normal timeout is kept.
    """
    if any(type(value) not in (int,float) or not math.isfinite(value)
           for value in (now,next_action,default)) or default<=0:
        raise ValueError('Finite clock values and a positive timeout are required')
    if not pending:
        return float(default)
    remaining = next_action-now
    # Finite operands can overflow their subtraction. Capping the wait remains
    # meaningful in that case; a past deadline still receives the minimum wait.
    return float(min(default,max(MIN_RECEIVE_TIMEOUT,remaining)))
