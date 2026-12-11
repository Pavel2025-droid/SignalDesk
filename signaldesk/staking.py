"""Persistent, explicitly selected stake progression for verified demo orders.

Amounts are units of the current demo account's currency. This module performs
no market or network operations. Order changes and progression changes belong
to the same SQLite transaction; callers own commits for all order methods.
"""
from __future__ import annotations

from contextlib import contextmanager
import math
import sqlite3


PROGRESSION_STAKES = (1, 3, 9, 27)
LEGACY_PROGRESSION_STAKES = (10, 30, 90, 270)
_MAX_SQLITE_INT = 2**63 - 1
_LOSS_AT_MAX = 'LOSS_AT_MAX_STAKE'


def _finite_number(value):
    # Python integers are finite, including values too large for float().
    return type(value) is int or (type(value) is float and math.isfinite(value))


class ProgressionPlan:
    """A persisted demo progression, or fixed stakes when never enabled.

    New plans use 1/3/9/27; existing plans retain their durable base of 1 or 10.
    A win or loss at the maximum returns to that base, and ties retain the step.
    Changing the base or explicitly restarting creates a new run. Unresolved
    orders prevent these changes; unapplied bindings also prevent base changes.
    """

    def __init__(self, db, enabled=False, restart=False, base_stake=None):
        if type(enabled) is not bool or type(restart) is not bool:
            raise ValueError('Progression flags must be explicit booleans')
        if restart and not enabled:
            raise ValueError('Restart requires the progressive demo plan')
        if base_stake is not None and (type(base_stake) is not int or base_stake not in (1, 10)):
            raise ValueError('Progression base must be 1 or 10')
        self.db = db
        try:
            with db:
                db.execute('''CREATE TABLE IF NOT EXISTS staking_state (
                    id INTEGER PRIMARY KEY CHECK(id=1),
                    run_id INTEGER NOT NULL CHECK(typeof(run_id)='integer' AND run_id>=1),
                    step INTEGER NOT NULL CHECK(typeof(step)='integer' AND step BETWEEN 0 AND 3),
                    blocked INTEGER NOT NULL CHECK(blocked IN (0,1)),
                    reason TEXT,
                    base_stake INTEGER NOT NULL DEFAULT 10 CHECK(base_stake IN (1,10)),
                    CHECK((blocked=0 AND reason IS NULL) OR
                          (blocked=1 AND step=3 AND reason='LOSS_AT_MAX_STAKE'))
                )''')
                db.execute('''CREATE TABLE IF NOT EXISTS staking_orders (
                    request_id INTEGER PRIMARY KEY CHECK(request_id>=1),
                    run_id INTEGER NOT NULL CHECK(typeof(run_id)='integer' AND run_id>=1),
                    step INTEGER NOT NULL CHECK(typeof(step)='integer' AND step BETWEEN 0 AND 3),
                    applied INTEGER NOT NULL CHECK(applied IN (0,1))
                )''')
                if not self._has_base_column():
                    # Old rows must keep their original 10/30/90/270 amounts,
                    # including any intent that still needs reconciliation.
                    self._configuration_lock()
                    if not self._has_base_column():
                        db.execute('''ALTER TABLE staking_state ADD COLUMN
                            base_stake INTEGER NOT NULL DEFAULT 10 CHECK(base_stake IN (1,10))''')
                state = self._state()
                db.execute('''CREATE UNIQUE INDEX IF NOT EXISTS staking_one_pending_per_run
                    ON staking_orders(run_id) WHERE applied=0''')
                change_base = state is not None and base_stake is not None and base_stake != state[5]
                if (restart or (base_stake is not None and (state is not None or enabled))
                        or (state is not None and state[3]) or (state is None and enabled)):
                    self._configuration_lock()
                    state = self._state()
                    change_base = state is not None and base_stake is not None and base_stake != state[5]
                if restart or change_base:
                    if self._has_unresolved_orders():
                        raise ValueError('Cannot change progression with unresolved demo orders')
                    if change_base and self.db.execute(
                            'SELECT 1 FROM staking_orders WHERE applied=0 LIMIT 1').fetchone():
                        raise ValueError('Cannot change progression base with unapplied order bindings')
                    run_id = state[1] + 1 if state else 1
                    if run_id > _MAX_SQLITE_INT:
                        raise ValueError('Progression run id exhausted')
                    selected_base = base_stake if base_stake is not None else (state[5] if state else 1)
                    db.execute('''INSERT INTO staking_state(id,run_id,step,blocked,reason,base_stake)
                        VALUES (1,?,0,0,NULL,?) ON CONFLICT(id) DO UPDATE SET
                        run_id=excluded.run_id,step=0,blocked=0,reason=NULL,
                        base_stake=excluded.base_stake''', (run_id, selected_base))
                elif state is not None and state[3]:
                    if self._has_unresolved_orders():
                        raise ValueError('Cannot migrate max-loss state with unresolved demo orders')
                    db.execute('''UPDATE staking_state SET step=0,blocked=0,reason=NULL
                        WHERE id=1 AND run_id=? AND blocked=1''', (state[1],))
                elif state is None and enabled:
                    selected_base = base_stake if base_stake is not None else 1
                    db.execute('''INSERT INTO staking_state(id,run_id,step,blocked,reason,base_stake)
                        VALUES (1,1,0,0,NULL,?)''', (selected_base,))
                self._state()
        except sqlite3.DatabaseError as exc:
            raise ValueError('Invalid progression database state') from exc

    def _has_base_column(self):
        return any(row[1] == 'base_stake' for row in self.db.execute('PRAGMA table_info(staking_state)'))

    def _configuration_lock(self):
        if not self.db.in_transaction:
            # Reserve the write lock before checking pending orders so an
            # intent from another connection cannot race a configuration change.
            self.db.execute('BEGIN IMMEDIATE')
        else:
            # A caller transaction may already own the lock; acquire it before
            # the checks when necessary without committing the caller's work.
            self.db.execute('UPDATE staking_state SET id=id WHERE id=1')

    @staticmethod
    def _steps(state):
        return PROGRESSION_STAKES if state[5] == 1 else LEGACY_PROGRESSION_STAKES

    def _state(self):
        """Read and validate persisted values, including pending bindings."""
        try:
            states = self.db.execute(
                'SELECT id,run_id,step,blocked,reason,base_stake FROM staking_state').fetchall()
            orders = self.db.execute(
                'SELECT request_id,run_id,step,applied FROM staking_orders').fetchall()
        except sqlite3.DatabaseError as exc:
            raise ValueError('Invalid progression database state') from exc
        if not states:
            if orders:
                raise ValueError('Order bindings exist without a progression state')
            return None
        if len(states) != 1:
            raise ValueError('Invalid progression singleton state')
        state = states[0]
        singleton, run_id, step, blocked, reason, base_stake = state
        if (type(singleton) is not int or singleton != 1
                or type(run_id) is not int or not 1 <= run_id <= _MAX_SQLITE_INT
                or type(step) is not int or not 0 <= step < len(PROGRESSION_STAKES)
                or type(blocked) is not int or blocked not in (0, 1)
                or type(base_stake) is not int or base_stake not in (1, 10)
                or (blocked == 0 and reason is not None)
                or (blocked == 1 and (step != len(PROGRESSION_STAKES)-1
                                      or reason != _LOSS_AT_MAX))):
            raise ValueError('Invalid progression state')
        pending_runs = set()
        for request_id, order_run, order_step, applied in orders:
            if (type(request_id) is not int or not 1 <= request_id <= _MAX_SQLITE_INT
                    or type(order_run) is not int or not 1 <= order_run <= run_id
                    or type(order_step) is not int
                    or not 0 <= order_step < len(PROGRESSION_STAKES)
                    or type(applied) is not int or applied not in (0, 1)):
                raise ValueError('Invalid progression order binding')
            if applied == 0:
                if order_run in pending_runs:
                    raise ValueError('Multiple pending progression orders')
                pending_runs.add(order_run)
                if order_run == run_id and (blocked or order_step != step):
                    raise ValueError('Pending order does not match progression state')
        return state

    def _has_unresolved_orders(self):
        exists = self.db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='demo_orders'").fetchone()
        if not exists:
            return False
        return self.db.execute("SELECT 1 FROM demo_orders "
            "WHERE status IN ('INTENT','OPEN','UNKNOWN') LIMIT 1").fetchone() is not None

    @contextmanager
    def _mutation(self):
        # An outermost RELEASE SAVEPOINT would commit. Start an ordinary
        # transaction first so even callers without `with db` retain ownership.
        if not self.db.in_transaction:
            self.db.execute('BEGIN')
        self.db.execute('SAVEPOINT staking_change')
        try:
            yield
        except BaseException:
            self.db.execute('ROLLBACK TO SAVEPOINT staking_change')
            self.db.execute('RELEASE SAVEPOINT staking_change')
            raise
        else:
            self.db.execute('RELEASE SAVEPOINT staking_change')

    def next_stake(self, fixed_stake):
        state = self._state()
        if state is None:
            return fixed_stake
        return None if state[3] else self._steps(state)[state[2]]

    def status(self):
        state = self._state()
        steps = self._steps(state) if state else PROGRESSION_STAKES
        return {
            'mode': 'progressive' if state else 'fixed',
            'steps': list(steps),
            'step': state[2] + 1 if state else None,
            'next_stake': (None if state[3] else steps[state[2]]) if state else None,
            'blocked': bool(state[3]) if state else False,
            'blocked_reason': state[4] if state else None,
            'run_id': state[1] if state else None,
            'base_stake': state[5] if state else None,
            'after_max_loss': f'reset_to_{steps[0]}',
        }

    @staticmethod
    def _request_id(request_id):
        if type(request_id) is not int or not 1 <= request_id <= _MAX_SQLITE_INT:
            raise ValueError('Invalid progression request id')

    def register_order(self, request_id, amount):
        """Bind an intent to the current step without committing its ledger."""
        state = self._state()
        if state is None:
            return
        self._request_id(request_id)
        if not _finite_number(amount) or amount != self._steps(state)[state[2]]:
            raise ValueError('Order amount does not match progression step')
        if state[3]:
            raise ValueError('Progression is blocked')
        if self.db.execute('SELECT 1 FROM staking_orders WHERE run_id=? AND applied=0',
                           (state[1],)).fetchone():
            raise ValueError('A progression order is still pending')
        if self.db.execute('SELECT 1 FROM staking_orders WHERE request_id=?',
                           (request_id,)).fetchone():
            raise ValueError('Progression request id already registered')
        with self._mutation():
            self.db.execute('''INSERT INTO staking_orders(request_id,run_id,step,applied)
                VALUES (?,?,?,0)''', (request_id, state[1], state[2]))

    def _bound_order(self, request_id):
        state = self._state()
        if state is None:
            return None
        self._request_id(request_id)
        row = self.db.execute('SELECT run_id,step,applied FROM staking_orders WHERE request_id=?',
                              (request_id,)).fetchone()
        if row is None or row[2]:
            return None
        if row[0] != state[1] or row[1] != state[2] or state[3]:
            raise ValueError('Order binding does not match the active progression')
        return state, row

    def settle_order(self, request_id, profit):
        """Apply once; a win or loss at the maximum resets to this plan's base."""
        bound = self._bound_order(request_id)
        if bound is None:
            return
        if not _finite_number(profit):
            raise ValueError('A finite numeric confirmed profit is required')
        try:
            ledger = self.db.execute('SELECT status,profit FROM demo_orders WHERE request_id=?',
                                     (request_id,)).fetchone()
        except sqlite3.DatabaseError as exc:
            raise ValueError('A closed ledger order is required to settle progression') from exc
        if ledger is None or ledger[0] != 'CLOSED':
            raise ValueError('A closed ledger order is required to settle progression')
        if not _finite_number(ledger[1]) or ledger[1] != profit:
            raise ValueError('Settlement profit must match the finite closed ledger profit')
        state, _ = bound
        step, blocked, reason = state[2], 0, None
        if profit > 0:
            step = 0
        elif profit < 0:
            if step == len(PROGRESSION_STAKES)-1:
                step = 0
            else:
                step += 1
        with self._mutation():
            updated = self.db.execute('''UPDATE staking_state SET step=?,blocked=?,reason=?
                WHERE id=1 AND run_id=? AND step=? AND blocked=0 AND base_stake=?''',
                (step, blocked, reason, state[1], state[2], state[5]))
            if updated.rowcount != 1:
                raise ValueError('Progression changed while settling an order')
            updated = self.db.execute('''UPDATE staking_orders SET applied=1
                WHERE request_id=? AND run_id=? AND step=? AND applied=0''',
                (request_id, state[1], state[2]))
            if updated.rowcount != 1:
                raise ValueError('Order binding changed while settling an order')

    def cancel_order(self, request_id):
        """Release a ledger-confirmed REJECTED intent without changing steps."""
        bound = self._bound_order(request_id)
        if bound is None:
            return
        state, _ = bound
        try:
            row = self.db.execute('SELECT status FROM demo_orders WHERE request_id=?',
                                  (request_id,)).fetchone()
        except sqlite3.DatabaseError as exc:
            raise ValueError('A rejected ledger order is required to cancel') from exc
        if row is None or row[0] != 'REJECTED':
            raise ValueError('Only a rejected ledger order can cancel its progression binding')
        with self._mutation():
            updated = self.db.execute('''UPDATE staking_orders SET applied=1
                WHERE request_id=? AND run_id=? AND step=? AND applied=0''',
                (request_id, state[1], state[2]))
            if updated.rowcount != 1:
                raise ValueError('Order binding changed while cancelling an order')


def progression_risk(base_stake=1, payout=0.92, win_rate=None):
    """Plain arithmetic about a progression cycle; it makes no claim about edge.

    ``payout`` is the net return on a winning stake (0.92 means 92%). Without an
    explicit ``win_rate`` the break-even rate for that payout is used. A cycle ends
    on the first win or after the last step, so the progression changes exposure
    and variance but not the expected result per staked unit.
    """
    if type(base_stake) is not int or base_stake not in (1, 10):
        raise ValueError('Progression base must be 1 or 10')
    if not _finite_number(payout) or not 0 < payout <= 1:
        raise ValueError('Payout must be a finite fraction above 0 and at most 1')
    break_even = 1 / (1 + payout)
    if win_rate is None:
        win_rate = break_even
    elif not _finite_number(win_rate) or not 0 <= win_rate <= 1:
        raise ValueError('Win rate must be a finite fraction from 0 to 1')
    stakes = LEGACY_PROGRESSION_STAKES if base_stake == 10 else PROGRESSION_STAKES
    return dict(
        stakes=stakes,
        full_cycle_loss=sum(stakes),
        break_even_win_rate=break_even,
        win_rate=float(win_rate),
        full_cycle_loss_probability=(1 - win_rate) ** len(stakes),
        expected_result_per_staked_unit=win_rate * payout - (1 - win_rate),
    )


def progression_warning(base_stake=1, payout=0.92):
    """One-paragraph risk notice printed when a progressive DEMO run starts."""
    risk = progression_risk(base_stake, payout)
    steps = '-'.join(str(step) for step in risk['stakes'])
    return (
        f"WARNING: progressive staking ({steps}) raises exposure; it does not change the "
        f"expected result per staked unit. A full losing cycle costs {risk['full_cycle_loss']} "
        f"units of the DEMO currency. At payout {payout:.0%} break-even needs a win rate of "
        f"{risk['break_even_win_rate']:.1%}; even at that rate a full losing cycle happens in "
        f"{risk['full_cycle_loss_probability']:.1%} of cycles. Saved legacy profiles use "
        f"10x amounts. DEMO only; this is not evidence of an edge."
    )
