"""Persisted cash limits for explicitly authorized virtual DEMO orders.

Only confirmed CLOSED profits change equity. Broker balance observations never
erase losses, increase risk budgets or reset a stop. Periods use Moscow time.
"""
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
import json
import math


MOSCOW = timezone(timedelta(hours=3))
EPSILON = 1e-9


def _number(value):
    try:
        return float(value) if type(value) in (int, float) and math.isfinite(value) else None
    except OverflowError:
        return None


@dataclass(frozen=True)
class RiskLimits:
    daily_loss: float = 40
    weekly_loss: float = 120
    max_drawdown: float = 40
    max_series_loss: float = 40

    def __post_init__(self):
        for value in asdict(self).values():
            if _number(value) is None or value <= 0:
                raise ValueError('DEMO cash limits must be finite positive amounts')


class ExecutionGuard:
    def __init__(self, db, limits=None):
        self.db = db
        self.limits = (limits if isinstance(limits, RiskLimits) else
                       RiskLimits(**limits) if isinstance(limits, dict) else RiskLimits())
        if limits is not None and not isinstance(limits, (RiskLimits, dict)):
            raise ValueError('Invalid DEMO cash limits')
        db.execute('''CREATE TABLE IF NOT EXISTS execution_guard_state(
            id INTEGER PRIMARY KEY CHECK(id=1),payload TEXT NOT NULL)''')
        db.commit()

    def _load(self):
        row = self.db.execute('SELECT payload FROM execution_guard_state WHERE id=1').fetchone()
        if not row:
            return dict(peak_closed_pnl=0.0, latched_reason=None, latched_at=None, reset_at=None,
                        observed_balance=None, observed_balance_at=None)
        try:
            state = json.loads(row[0])
            if (not isinstance(state,dict) or _number(state.get('peak_closed_pnl')) is None or
                    state['peak_closed_pnl'] < 0 or
                    state.get('latched_reason') is not None and
                    (not isinstance(state['latched_reason'],str) or not state['latched_reason']) or
                    any(state.get(key) is not None and
                        (_number(state[key]) is None or state[key]<0)
                        for key in ('reset_at','latched_at','observed_balance','observed_balance_at'))):
                raise ValueError()
            return state
        except (ValueError, TypeError, KeyError):
            raise ValueError('Invalid persisted DEMO risk state') from None

    def _save(self, state):
        self.db.execute('INSERT OR REPLACE INTO execution_guard_state VALUES (1,?)',
                        (json.dumps(state, allow_nan=False, sort_keys=True),))

    @staticmethod
    def _periods(now):
        day = datetime.fromtimestamp(now, MOSCOW).replace(hour=0, minute=0, second=0, microsecond=0)
        week = day-timedelta(days=day.weekday())
        return day.timestamp(), week.timestamp()

    def assess(self, stake, now, balance=None):
        """Return a decision and persist its peak/stop without committing a caller transaction."""
        if _number(stake) is None or stake <= 0 or _number(now) is None or now < 0:
            raise ValueError('Valid stake and risk assessment timestamp required')
        if balance is not None and (_number(balance) is None or balance < 0):
            raise ValueError('Valid observed DEMO balance required')
        owned = not self.db.in_transaction
        if owned:
            self.db.execute('BEGIN IMMEDIATE')
        try:
            state = self._load()
            if balance is not None:
                state.update(observed_balance=float(balance), observed_balance_at=float(now))
            day, week = self._periods(now)
            rows = self.db.execute('''SELECT status,amount,profit,closed,created FROM demo_orders
                ORDER BY COALESCE(closed,created),request_id''').fetchall()
            daily = weekly = total = series = pending = prefix_peak = 0.0
            first_closed = last_closed = None
            ledger_valid = True
            for status, amount, profit, closed, created in rows:
                if status not in ('INTENT','OPEN','UNKNOWN','CLOSED','REJECTED'):
                    ledger_valid = False
                    continue
                if status in ('INTENT','OPEN','UNKNOWN'):
                    if _number(amount) is None or amount <= 0:
                        ledger_valid = False
                    else:
                        pending += amount
                if status != 'CLOSED':
                    continue
                if (_number(amount) is None or amount<=0 or _number(profit) is None or
                        _number(closed) is None or _number(created) is None or
                        not 0<=created<=closed<=now):
                    ledger_valid = False
                    continue
                if state.get('reset_at') is not None and closed <= state['reset_at']:
                    continue
                total += profit
                prefix_peak = max(prefix_peak,total)
                first_closed = closed if first_closed is None else min(first_closed,closed)
                last_closed = closed if last_closed is None else max(last_closed,closed)
                if closed >= day:
                    daily += profit
                if closed >= week:
                    weekly += profit
                if profit > 0:
                    series = 0.0
                elif profit < 0:
                    series -= profit
            peak = max(state['peak_closed_pnl'], prefix_peak, total, 0.0)
            drawdown = max(0.0, peak-total)
            state['peak_closed_pnl'] = peak
            losses = dict(daily_loss=max(0.0,-daily), weekly_loss=max(0.0,-weekly),
                          max_drawdown=drawdown, max_series_loss=series)
            codes = dict(daily_loss='DAILY_LOSS_LIMIT', weekly_loss='WEEKLY_LOSS_LIMIT',
                         max_drawdown='DRAWDOWN_LIMIT', max_series_loss='SERIES_LOSS_LIMIT')
            reasons = []
            if state.get('latched_reason'):
                reasons.append(state['latched_reason'])
            if not ledger_valid:
                reasons.append('INVALID_CLOSED_LEDGER')
            if pending:
                reasons.append('PENDING_DEMO_ORDER')
            budgets = {}
            for key, limit in asdict(self.limits).items():
                budgets[key] = max(0.0, float(limit)-losses[key]-pending)
                if stake-budgets[key] > EPSILON:
                    reasons.append(codes[key])
            if balance is None:
                reasons.append('DEMO_BALANCE_UNVERIFIED')
            elif balance+EPSILON < stake:
                reasons.append('INSUFFICIENT_DEMO_BALANCE')
            latch = next((r for r in reasons if r in set(codes.values())|{'INVALID_CLOSED_LEDGER'}),None)
            if latch and not state.get('latched_reason'):
                state.update(latched_reason=latch, latched_at=float(now))
            self._save(state)
            if owned:
                self.db.commit()
            return dict(allowed=not reasons, reasons=list(dict.fromkeys(reasons)),
                        limits=asdict(self.limits), losses=losses, remaining=budgets,
                        closed_pnl=total, peak_closed_pnl=peak, pending_exposure=pending,
                        daily_start=day, weekly_start=week, observed_balance=state.get('observed_balance'),
                        risk_scope='current_analysis_ledger',first_closed_ts=first_closed,last_closed_ts=last_closed,
                        latched_reason=state.get('latched_reason'), latched_at=state.get('latched_at'))
        except Exception:
            if owned:
                self.db.rollback()
            raise

    def reset(self, now):
        """Explicit separate operator action; unresolved orders prevent resets."""
        if _number(now) is None or now < 0:
            raise ValueError('Valid manual reset timestamp required')
        owned = not self.db.in_transaction
        if owned:
            self.db.execute('BEGIN IMMEDIATE')
        try:
            if self.db.execute("SELECT 1 FROM demo_orders WHERE status IN ('INTENT','OPEN','UNKNOWN') LIMIT 1").fetchone():
                raise ValueError('Cannot reset DEMO risk with unresolved orders')
            self._save(dict(peak_closed_pnl=0.0,latched_reason=None,latched_at=None,reset_at=float(now),
                            observed_balance=None,observed_balance_at=None))
            if owned:
                self.db.commit()
        except Exception:
            if owned:
                self.db.rollback()
            raise
