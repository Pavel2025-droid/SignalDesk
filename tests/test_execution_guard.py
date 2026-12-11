"""Virtual cash budgets from confirmed ledgers; no broker requests."""
from datetime import datetime
from pathlib import Path
import sqlite3
import tempfile
import unittest

from signaldesk.execution_guard import ExecutionGuard,RiskLimits


class ExecutionGuardTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'risk.sqlite3'
        self.db=sqlite3.connect(self.path);self.addCleanup(self.db.close)
        self.db.execute('''CREATE TABLE demo_orders(request_id INTEGER PRIMARY KEY,status TEXT,
            amount REAL,profit REAL,closed REAL,created REAL)''')
        self.now=datetime.fromisoformat('2026-11-24T00:30:00+03:00').timestamp()
        self.guard=ExecutionGuard(self.db)

    def close(self,profit,at=None):
        at=self.now if at is None else at
        self.db.execute("INSERT INTO demo_orders(status,amount,profit,closed,created) VALUES ('CLOSED',?,?,?,?)",
                        (max(1,abs(profit)),profit,at,at-60));self.db.commit()

    def test_one_three_nine_twentyseven_losses_stop_and_latch_after_restart(self):
        now=self.now
        for index,stake in enumerate((1,3,9,27)):
            self.assertTrue(self.guard.assess(stake,now,50000)['allowed'])
            self.close(-stake,now);now+=120
        stopped=self.guard.assess(1,now,49960)
        self.assertFalse(stopped['allowed'])
        self.assertEqual(stopped['losses']['daily_loss'],40)
        self.assertEqual(stopped['latched_reason'],'DAILY_LOSS_LIMIT')
        restored=ExecutionGuard(self.db)
        next_day=restored.assess(1,now+86400,1000000)
        self.assertFalse(next_day['allowed'])
        self.assertEqual(next_day['latched_reason'],'DAILY_LOSS_LIMIT')

    def test_next_stake_cannot_exceed_remaining_cash_budget(self):
        self.close(-20)
        decision=self.guard.assess(27,self.now+1,50000)
        self.assertFalse(decision['allowed'])
        self.assertEqual(decision['remaining']['daily_loss'],20)
        self.assertIn('DAILY_LOSS_LIMIT',decision['reasons'])

    def test_drawdown_reconstructs_closed_equity_peak_and_ignores_deposit(self):
        self.close(20,self.now-120);self.close(-15,self.now-1)
        guard=ExecutionGuard(self.db,RiskLimits(1000,1000,20,1000))
        before=guard.assess(5,self.now,50000)
        self.assertTrue(before['allowed'])
        self.assertEqual(before['losses']['max_drawdown'],15)
        after=guard.assess(6,self.now+1,1000000)
        self.assertFalse(after['allowed'])
        self.assertIn('DRAWDOWN_LIMIT',after['reasons'])
        self.assertEqual(after['peak_closed_pnl'],20)

    def test_moscow_daily_and_weekly_boundaries_are_not_utc_midnight(self):
        guard=ExecutionGuard(self.db,RiskLimits(40,120,1000,1000))
        sunday=datetime.fromisoformat('2026-11-22T23:59:00+03:00').timestamp()
        monday=datetime.fromisoformat('2026-11-23T00:01:00+03:00').timestamp()
        self.close(-30,sunday)
        self.assertTrue(guard.assess(5,sunday+1,50000)['allowed'])
        reset=guard.assess(30,monday,50000)
        self.assertTrue(reset['allowed'])
        self.assertEqual(reset['losses']['daily_loss'],0)
        self.assertEqual(reset['losses']['weekly_loss'],0)
        self.assertEqual(datetime.fromtimestamp(reset['daily_start'],__import__('signaldesk.execution_guard',fromlist=['MOSCOW']).MOSCOW).hour,0)

    def test_previous_moscow_day_counts_toward_same_week(self):
        self.close(-30,self.now-3600)  # Monday 23:30 MSK.
        guard=ExecutionGuard(self.db,RiskLimits(40,50,1000,1000))
        stopped=guard.assess(25,self.now,50000)
        self.assertEqual(stopped['losses']['daily_loss'],0)
        self.assertEqual(stopped['losses']['weekly_loss'],30)
        self.assertIn('WEEKLY_LOSS_LIMIT',stopped['reasons'])

    def test_win_resets_series_and_tie_does_not(self):
        guard=ExecutionGuard(self.db,RiskLimits(1000,1000,1000,40))
        self.close(-9,self.now-300);self.close(0,self.now-200)
        self.assertEqual(guard.assess(1,self.now,50000)['losses']['max_series_loss'],9)
        self.close(2,self.now+1)
        self.assertEqual(guard.assess(1,self.now+2,50000)['losses']['max_series_loss'],0)

    def test_pending_exposure_blocks_new_order_and_reset(self):
        self.db.execute("INSERT INTO demo_orders VALUES(1,'UNKNOWN',27,NULL,NULL,?)",(self.now,));self.db.commit()
        result=self.guard.assess(1,self.now,50000)
        self.assertFalse(result['allowed'])
        self.assertEqual(result['pending_exposure'],27)
        self.assertIn('PENDING_DEMO_ORDER',result['reasons'])
        with self.assertRaises(ValueError):self.guard.reset(self.now)

    def test_manual_reset_is_explicit_and_does_not_modify_trade_ledger(self):
        self.close(-40)
        self.assertFalse(self.guard.assess(1,self.now,50000)['allowed'])
        original=self.db.execute('SELECT * FROM demo_orders').fetchall()
        self.guard.reset(self.now+1)
        self.assertTrue(self.guard.assess(1,self.now+2,50000)['allowed'])
        self.assertEqual(self.db.execute('SELECT * FROM demo_orders').fetchall(),original)

    def test_guard_does_not_commit_callers_intent_transaction(self):
        self.db.execute('BEGIN IMMEDIATE')
        self.guard.assess(1,self.now,50000)
        self.assertTrue(self.db.in_transaction)
        self.db.rollback()
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM execution_guard_state').fetchone()[0],0)

    def test_bad_cash_limits_and_unverified_balance_cannot_allow_entry(self):
        for value in (0,-1,float('nan'),float('inf'),True,'40'):
            with self.subTest(value=value),self.assertRaises(ValueError):RiskLimits(daily_loss=value)
        self.assertIn('DEMO_BALANCE_UNVERIFIED',self.guard.assess(1,self.now)['reasons'])
        self.assertIn('INSUFFICIENT_DEMO_BALANCE',self.guard.assess(3,self.now,2)['reasons'])

    def test_invalid_closed_profit_is_a_persisted_stop(self):
        self.db.execute("INSERT INTO demo_orders VALUES(1,'CLOSED',1,NULL,?,?)",(self.now,self.now-60));self.db.commit()
        result=self.guard.assess(1,self.now,50000)
        self.assertFalse(result['allowed'])
        self.assertEqual(result['latched_reason'],'INVALID_CLOSED_LEDGER')
        self.assertEqual(result['risk_scope'],'current_analysis_ledger')

    def test_invalid_closed_amount_or_chronology_cannot_fund_new_orders(self):
        cases=[(None,self.now,self.now-60),(0,self.now,self.now-60),
               (-1,self.now,self.now-60),(1,self.now,self.now+1),
               (1,self.now+1,self.now-60)]
        for amount,closed,created in cases:
            with self.subTest(amount=amount,closed=closed,created=created):
                with self.db:
                    self.db.execute('DELETE FROM demo_orders')
                    self.db.execute('DELETE FROM execution_guard_state')
                    self.db.execute("INSERT INTO demo_orders VALUES(1,'CLOSED',?,20,?,?)",
                                    (amount,closed,created))
                result=self.guard.assess(1,self.now,50000)
                self.assertFalse(result['allowed'])
                self.assertEqual(result['latched_reason'],'INVALID_CLOSED_LEDGER')

    def test_unrecognized_order_status_is_not_silently_ignored(self):
        for status in (None,'','closed','UNRECOGNIZED'):
            with self.subTest(status=status):
                with self.db:
                    self.db.execute('DELETE FROM demo_orders')
                    self.db.execute('DELETE FROM execution_guard_state')
                    self.db.execute('INSERT INTO demo_orders VALUES(1,?,1,NULL,NULL,?)',
                                    (status,self.now))
                result=self.guard.assess(1,self.now,50000)
                self.assertFalse(result['allowed'])
                self.assertIn('INVALID_CLOSED_LEDGER',result['reasons'])

    def test_invalid_persisted_state_shape_has_a_clear_error(self):
        for payload in ('[]','null','{"peak_closed_pnl":0,"latched_reason":false}'):
            with self.subTest(payload=payload):
                with self.db:
                    self.db.execute('INSERT OR REPLACE INTO execution_guard_state VALUES (1,?)',(payload,))
                with self.assertRaisesRegex(ValueError,'Invalid persisted DEMO risk state'):
                    self.guard.assess(1,self.now,50000)


if __name__=='__main__':unittest.main()
