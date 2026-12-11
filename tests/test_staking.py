from pathlib import Path
import sqlite3
import tempfile
import unittest

from signaldesk.staking import ProgressionPlan


class ProgressionPlanTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'staking.sqlite3'
        self.db = sqlite3.connect(self.path)
        self.addCleanup(self.db.close)
        self.db.execute('CREATE TABLE demo_orders(request_id INTEGER PRIMARY KEY,status TEXT,profit REAL)')
        self.db.commit()
        self.request_id = 0

    def register(self, plan, amount=None):
        self.request_id += 1
        rid = self.request_id
        amount = plan.next_stake(20) if amount is None else amount
        with self.db:
            self.db.execute("INSERT INTO demo_orders(request_id,status) VALUES (?,'INTENT')", (rid,))
            plan.register_order(rid, amount)
        return rid

    def settle(self, plan, rid, profit):
        with self.db:
            self.db.execute("UPDATE demo_orders SET status='CLOSED',profit=? WHERE request_id=?", (profit,rid))
            plan.settle_order(rid, profit)

    def lose(self, plan):
        amount = plan.next_stake(20)
        rid = self.register(plan, amount)
        self.settle(plan, rid, -amount)
        return rid

    def reopen(self):
        self.db.close()
        self.db = sqlite3.connect(self.path)
        self.addCleanup(self.db.close)
        return ProgressionPlan(self.db)

    def seed_legacy_block(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=10)
        self.lose(plan)
        with self.db:
            self.db.execute("UPDATE staking_state SET run_id=7,step=3,blocked=1,reason='LOSS_AT_MAX_STAKE' WHERE id=1")
        return self.db.execute('SELECT * FROM staking_orders').fetchall(), \
            self.db.execute('SELECT * FROM demo_orders').fetchall()

    def test_fixed_plan_and_unbound_results_do_not_start_progression(self):
        fixed = ProgressionPlan(self.db)
        self.assertEqual(fixed.status()['mode'], 'fixed')
        self.assertEqual(fixed.next_stake(20), 20)
        before = fixed.status().copy()
        fixed.register_order(1, 20)
        fixed.settle_order(1, -20)
        fixed.cancel_order(1)
        self.assertEqual(fixed.status(), before)

        plan = ProgressionPlan(self.db, enabled=True, base_stake=10)
        before = plan.status().copy()
        plan.settle_order(999, -10)
        plan.cancel_order(999)
        self.assertEqual(plan.status(), before)

    def test_fresh_default_profile_completes_two_one_unit_cycles(self):
        plan = ProgressionPlan(self.db, enabled=True)
        self.assertEqual(plan.status()['base_stake'], 1)
        self.assertEqual(tuple(plan.status()['steps']), (1, 3, 9, 27))
        self.assertEqual(plan.status()['after_max_loss'], 'reset_to_1')
        run_id = plan.status()['run_id']
        for index, amount in enumerate((1, 3, 9, 27) * 2):
            with self.subTest(index=index, amount=amount):
                self.assertEqual(plan.next_stake(20), amount)
                self.assertEqual(plan.status()['step'], index % 4 + 1)
                self.lose(plan)
                self.assertFalse(plan.status()['blocked'])
                self.assertIsNone(plan.status()['blocked_reason'])
                self.assertEqual(plan.status()['run_id'], run_id)
        self.assertEqual(plan.next_stake(20), 1)
        self.assertEqual(plan.status()['step'], 1)
        restored = self.reopen()
        self.assertEqual(restored.status()['base_stake'], 1)
        self.assertEqual(restored.status()['run_id'], run_id)
        self.assertEqual(restored.next_stake(20), 1)

    def test_profile_change_starts_new_run_only_after_pending_orders_resolve(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=10)
        self.lose(plan)
        before = plan.status().copy()
        bindings = self.db.execute('SELECT * FROM staking_orders').fetchall()
        for status in ('INTENT', 'OPEN', 'UNKNOWN'):
            with self.subTest(status=status):
                with self.db:
                    self.db.execute('INSERT OR REPLACE INTO demo_orders(request_id,status) VALUES (99,?)', (status,))
                ledger = self.db.execute('SELECT * FROM demo_orders').fetchall()
                with self.assertRaises(ValueError):
                    ProgressionPlan(self.db, enabled=True, base_stake=1)
                self.assertEqual(plan.status(), before)
                self.assertEqual(self.db.execute('SELECT * FROM staking_orders').fetchall(), bindings)
                self.assertEqual(self.db.execute('SELECT * FROM demo_orders').fetchall(), ledger)
        with self.db:
            self.db.execute("UPDATE demo_orders SET status='REJECTED' WHERE request_id=99")
        changed = ProgressionPlan(self.db, enabled=True, base_stake=1)
        self.assertEqual(changed.status()['base_stake'], 1)
        self.assertEqual(changed.status()['step'], 1)
        self.assertEqual(changed.status()['run_id'], before['run_id'] + 1)
        self.assertEqual(changed.next_stake(20), 1)
        self.assertEqual(changed.status()['after_max_loss'], 'reset_to_1')
        self.assertEqual(self.db.execute('SELECT * FROM staking_orders').fetchall(), bindings)

    def test_same_base_and_reconnect_preserve_step_run_and_pending_binding(self):
        for base, next_amount in ((1, 3), (10, 30)):
            with self.subTest(base_stake=base):
                plan = ProgressionPlan(self.db, enabled=True, base_stake=base)
                self.lose(plan)
                rid = self.register(plan)
                before = plan.status().copy()
                bindings = self.db.execute('SELECT * FROM staking_orders').fetchall()
                selected = ProgressionPlan(self.db, enabled=True, base_stake=base)
                self.assertEqual(selected.status(), before)
                self.assertEqual(selected.next_stake(20), next_amount)
                restored = self.reopen()
                self.assertEqual(restored.status(), before)
                self.assertEqual(self.db.execute('SELECT * FROM staking_orders').fetchall(), bindings)
                with self.db:
                    self.db.execute("UPDATE demo_orders SET status='REJECTED' WHERE request_id=?", (rid,))
                    restored.cancel_order(rid)

    def test_old_schema_adds_default_ten_without_changing_pending_legacy_profile(self):
        self.db.executescript("""
            CREATE TABLE staking_state (
                id INTEGER PRIMARY KEY CHECK(id=1),
                run_id INTEGER NOT NULL CHECK(typeof(run_id)='integer' AND run_id>=1),
                step INTEGER NOT NULL CHECK(typeof(step)='integer' AND step BETWEEN 0 AND 3),
                blocked INTEGER NOT NULL CHECK(blocked IN (0,1)),
                reason TEXT,
                CHECK((blocked=0 AND reason IS NULL) OR
                      (blocked=1 AND step=3 AND reason='LOSS_AT_MAX_STAKE')));
            CREATE TABLE staking_orders (
                request_id INTEGER PRIMARY KEY CHECK(request_id>=1),
                run_id INTEGER NOT NULL CHECK(typeof(run_id)='integer' AND run_id>=1),
                step INTEGER NOT NULL CHECK(typeof(step)='integer' AND step BETWEEN 0 AND 3),
                applied INTEGER NOT NULL CHECK(applied IN (0,1)));
            INSERT INTO staking_state VALUES (1,7,2,0,NULL);
            INSERT INTO staking_orders VALUES (91,7,2,0);
            INSERT INTO demo_orders(request_id,status) VALUES (91,'OPEN');
        """)
        columns = {row[1] for row in self.db.execute('PRAGMA table_info(staking_state)')}
        self.assertNotIn('base_stake', columns)
        bindings = self.db.execute('SELECT * FROM staking_orders').fetchall()
        ledger = self.db.execute('SELECT * FROM demo_orders').fetchall()
        restored = ProgressionPlan(self.db)
        self.assertEqual(restored.status()['base_stake'], 10)
        self.assertEqual(tuple(restored.status()['steps']), (10, 30, 90, 270))
        self.assertEqual(restored.status()['after_max_loss'], 'reset_to_10')
        self.assertEqual(restored.status()['run_id'], 7)
        self.assertEqual(restored.status()['step'], 3)
        self.assertEqual(restored.next_stake(20), 90)
        self.assertEqual(self.db.execute('SELECT * FROM staking_orders').fetchall(), bindings)
        self.assertEqual(self.db.execute('SELECT * FROM demo_orders').fetchall(), ledger)
        columns = {row[1]: row for row in self.db.execute('PRAGMA table_info(staking_state)')}
        self.assertEqual(columns['base_stake'][4], '10')
        self.assertEqual(self.db.execute('SELECT base_stake FROM staking_state').fetchone(), (10,))

    def test_eight_losses_complete_two_cycles_without_blocking_or_new_run(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=10)
        self.assertEqual(plan.status()['mode'], 'progressive')
        self.assertEqual(tuple(plan.status()['steps']), (10, 30, 90, 270))
        self.assertEqual(plan.status()['after_max_loss'], 'reset_to_10')
        run_id = plan.status()['run_id']
        self.assertTrue(run_id)
        for cycle in range(2):
            for step, amount in enumerate((10, 30, 90, 270), 1):
                with self.subTest(cycle=cycle, step=step):
                    self.assertEqual(plan.status()['step'], step)
                    self.assertEqual(plan.next_stake(20), amount)
                    self.assertFalse(plan.status()['blocked'])
                    self.lose(plan)
                self.assertFalse(plan.status()['blocked'])
                self.assertIsNone(plan.status()['blocked_reason'])
                self.assertEqual(plan.status()['run_id'], run_id)
            self.assertEqual(plan.status()['step'], 1)
            self.assertEqual(plan.next_stake(20), 10)

        restored = self.reopen()
        self.assertEqual(restored.status()['mode'], 'progressive')
        self.assertEqual(restored.status()['run_id'], run_id)
        self.assertFalse(restored.status()['blocked'])
        self.assertEqual(restored.status()['step'], 1)
        self.assertEqual(restored.next_stake(20), 10)

    def test_legacy_max_loss_block_migrates_without_changing_run_or_history(self):
        bindings, ledger = self.seed_legacy_block()
        migrated = ProgressionPlan(self.db)
        self.assertEqual(migrated.status()['mode'], 'progressive')
        self.assertEqual(migrated.status()['run_id'], 7)
        self.assertEqual(migrated.status()['step'], 1)
        self.assertEqual(migrated.next_stake(20), 10)
        self.assertFalse(migrated.status()['blocked'])
        self.assertIsNone(migrated.status()['blocked_reason'])
        self.assertEqual(migrated.status()['after_max_loss'], 'reset_to_10')
        self.assertEqual(self.db.execute('SELECT * FROM staking_orders').fetchall(), bindings)
        self.assertEqual(self.db.execute('SELECT * FROM demo_orders').fetchall(), ledger)
        restored = self.reopen()
        self.assertEqual(restored.status()['run_id'], 7)
        self.assertEqual(restored.next_stake(20), 10)

    def test_legacy_max_loss_block_is_not_cleared_with_unresolved_ledger(self):
        bindings, _ = self.seed_legacy_block()
        before = self.db.execute('SELECT * FROM staking_state').fetchall()
        for status in ('INTENT', 'OPEN', 'UNKNOWN'):
            with self.subTest(status=status):
                with self.db:
                    self.db.execute('INSERT OR REPLACE INTO demo_orders(request_id,status) VALUES (99,?)', (status,))
                ledger = self.db.execute('SELECT * FROM demo_orders').fetchall()
                with self.assertRaises(ValueError):
                    ProgressionPlan(self.db)
                self.assertEqual(self.db.execute('SELECT * FROM staking_state').fetchall(), before)
                self.assertEqual(self.db.execute('SELECT * FROM staking_orders').fetchall(), bindings)
                self.assertEqual(self.db.execute('SELECT * FROM demo_orders').fetchall(), ledger)

    def test_legacy_block_migration_rolls_back_if_state_update_fails(self):
        bindings, ledger = self.seed_legacy_block()
        before = self.db.execute('SELECT * FROM staking_state').fetchall()
        with self.db:
            self.db.execute("""CREATE TRIGGER fail_legacy_migration BEFORE UPDATE ON staking_state
                BEGIN SELECT RAISE(ABORT, 'forced migration failure'); END""")
        with self.assertRaises(ValueError):
            ProgressionPlan(self.db)
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(self.db.execute('SELECT * FROM staking_state').fetchall(), before)
        self.assertEqual(self.db.execute('SELECT * FROM staking_orders').fetchall(), bindings)
        self.assertEqual(self.db.execute('SELECT * FROM demo_orders').fetchall(), ledger)
        with self.db:
            self.db.execute('DROP TRIGGER fail_legacy_migration')
        self.assertEqual(ProgressionPlan(self.db).next_stake(20), 10)

    def test_migration_preserves_every_unblocked_step_and_run(self):
        ProgressionPlan(self.db, enabled=True, base_stake=10)
        for step, amount in enumerate((10, 30, 90, 270)):
            with self.subTest(step=step):
                with self.db:
                    self.db.execute('UPDATE staking_state SET run_id=7,step=? WHERE id=1', (step,))
                before = self.db.execute('SELECT * FROM staking_state').fetchall()
                restored = ProgressionPlan(self.db)
                self.assertEqual(restored.status()['run_id'], 7)
                self.assertEqual(restored.status()['step'], step + 1)
                self.assertEqual(restored.next_stake(20), amount)
                self.assertFalse(restored.status()['blocked'])
                self.assertEqual(self.db.execute('SELECT * FROM staking_state').fetchall(), before)

    def test_existing_unblocked_plan_restores_without_enabled_flag(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=10)
        self.lose(plan)
        run_id = plan.status()['run_id']
        restored = self.reopen()
        self.assertEqual(restored.next_stake(20), 30)
        self.assertEqual(restored.status()['step'], 2)
        self.assertEqual(restored.status()['run_id'], run_id)
        self.assertEqual(ProgressionPlan(self.db, enabled=True, base_stake=10).next_stake(1), 30)

    def test_win_at_any_step_resets_to_ten(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=10)
        for step in range(1, 5):
            with self.subTest(step=step):
                if step > 1:
                    plan = ProgressionPlan(self.db, enabled=True, restart=True, base_stake=10)
                for _ in range(step - 1):
                    self.lose(plan)
                amount = plan.next_stake(20)
                rid = self.register(plan, amount)
                self.settle(plan, rid, amount * .89)
                self.assertEqual(plan.next_stake(20), 10)
                self.assertEqual(plan.status()['step'], 1)
                self.assertFalse(plan.status()['blocked'])

    def test_zero_profit_keeps_each_step(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=10)
        for step, amount in enumerate((10, 30, 90, 270), 1):
            with self.subTest(step=step):
                rid = self.register(plan)
                self.settle(plan, rid, 0)
                self.assertEqual(plan.next_stake(20), amount)
                self.assertEqual(plan.status()['step'], step)
                self.assertFalse(plan.status()['blocked'])
                if step < 4:
                    self.lose(plan)

    def test_duplicate_settlement_cannot_advance_twice_or_reverse_result(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=10)
        rid = self.lose(plan)
        before = plan.status().copy()
        with self.db:
            plan.settle_order(rid, -10)
            plan.settle_order(rid, 8.9)
        self.assertEqual(plan.status(), before)
        self.assertEqual(plan.next_stake(20), 30)

    def test_register_rejects_wrong_step_amount_and_second_pending_order(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=10)
        with self.assertRaises(ValueError):
            with self.db:
                self.db.execute("INSERT INTO demo_orders(request_id,status) VALUES (99,'INTENT')")
                plan.register_order(99, 30)
        self.assertEqual(plan.next_stake(20), 10)
        self.register(plan)
        with self.assertRaises(ValueError):
            with self.db:
                self.db.execute("INSERT INTO demo_orders(request_id,status) VALUES (100,'INTENT')")
                plan.register_order(100, 10)
        self.assertEqual(plan.next_stake(20), 10)

    def test_invalid_profit_does_not_settle_or_change_step(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=10)
        rid = self.register(plan)
        for profit in (True, False, float('nan'), float('inf'), float('-inf')):
            with self.subTest(profit=repr(profit)):
                with self.assertRaises(ValueError):
                    with self.db:
                        self.db.execute("UPDATE demo_orders SET status='CLOSED' WHERE request_id=?", (rid,))
                        plan.settle_order(rid, profit)
                self.assertEqual(plan.next_stake(20), 10)
        self.settle(plan, rid, -10)
        self.assertEqual(plan.next_stake(20), 30)

    def test_finite_profit_without_closed_ledger_cannot_advance_progression(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=1)
        rid = self.register(plan)
        for status in ('INTENT','OPEN','UNKNOWN','REJECTED'):
            with self.subTest(status=status):
                with self.db:
                    self.db.execute('UPDATE demo_orders SET status=? WHERE request_id=?',(status,rid))
                before = plan.status()
                with self.assertRaisesRegex(ValueError,'closed ledger order'):
                    plan.settle_order(rid,-1)
                self.assertEqual(plan.status(),before)
                self.assertEqual(self.db.execute('SELECT applied FROM staking_orders WHERE request_id=?',(rid,)).fetchone(),(0,))
        self.settle(plan,rid,-1)
        self.assertEqual(plan.next_stake(20),3)

    def test_settlement_must_match_finite_closed_ledger_profit(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=1)
        rid = self.register(plan)
        for ledger_profit,passed_profit in ((-1,.92),(None,-1),(float('inf'),-1),('unknown',-1)):
            with self.subTest(ledger_profit=ledger_profit,passed_profit=passed_profit):
                with self.db:
                    self.db.execute("UPDATE demo_orders SET status='CLOSED',profit=? WHERE request_id=?",(ledger_profit,rid))
                before=plan.status()
                with self.assertRaisesRegex(ValueError,'match the finite closed ledger profit'):
                    plan.settle_order(rid,passed_profit)
                self.assertEqual(plan.status(),before)
                self.assertEqual(self.db.execute('SELECT applied FROM staking_orders WHERE request_id=?',(rid,)).fetchone(),(0,))
        self.settle(plan,rid,-1)
        self.assertEqual(plan.next_stake(20),3)

    def test_cancel_rejected_order_frees_binding_without_advancing(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=10)
        rid = self.register(plan)
        with self.assertRaises(ValueError):
            plan.cancel_order(rid)
        with self.db:
            self.db.execute("UPDATE demo_orders SET status='REJECTED' WHERE request_id=?", (rid,))
            plan.cancel_order(rid)
        self.assertEqual(plan.next_stake(20), 10)
        with self.db:
            plan.settle_order(rid, -10)
        self.assertEqual(plan.next_stake(20), 10)
        next_rid = self.register(plan)
        self.settle(plan, next_rid, -10)
        self.assertEqual(plan.next_stake(20), 30)

    def test_restart_requires_enabled_flag_and_no_pending_local_order(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=10)
        run_id = plan.status()['run_id']
        with self.assertRaises(ValueError):
            ProgressionPlan(self.db, restart=True)
        for status in ('INTENT', 'OPEN', 'UNKNOWN'):
            with self.subTest(status=status):
                with self.db:
                    self.db.execute('INSERT OR REPLACE INTO demo_orders(request_id,status) VALUES (99,?)', (status,))
                with self.assertRaises(ValueError):
                    ProgressionPlan(self.db, enabled=True, restart=True, base_stake=10)
                self.assertEqual(plan.status()['run_id'], run_id)
        with self.db:
            self.db.execute("UPDATE demo_orders SET status='REJECTED' WHERE request_id=99")
        restarted = ProgressionPlan(self.db, enabled=True, restart=True, base_stake=10)
        self.assertNotEqual(restarted.status()['run_id'], run_id)

    def test_register_leaves_transaction_open_and_rolls_back_with_ledger(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=10)
        with self.assertRaisesRegex(RuntimeError, 'force rollback'):
            with self.db:
                self.db.execute("INSERT INTO demo_orders(request_id,status) VALUES (1,'INTENT')")
                plan.register_order(1, 10)
                self.assertTrue(self.db.in_transaction)
                raise RuntimeError('force rollback')
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM demo_orders').fetchone()[0], 0)
        self.assertEqual(plan.next_stake(20), 10)
        rid = self.register(plan)
        self.settle(plan, rid, -10)
        self.assertEqual(plan.next_stake(20), 30)

    def test_settlement_leaves_transaction_open_and_rolls_back_with_ledger(self):
        plan = ProgressionPlan(self.db, enabled=True, base_stake=10)
        rid = self.register(plan)
        with self.assertRaisesRegex(RuntimeError, 'force rollback'):
            with self.db:
                self.db.execute("UPDATE demo_orders SET status='CLOSED',profit=-10 WHERE request_id=?", (rid,))
                plan.settle_order(rid, -10)
                self.assertTrue(self.db.in_transaction)
                raise RuntimeError('force rollback')
        self.assertEqual(self.db.execute('SELECT status FROM demo_orders WHERE request_id=?', (rid,)).fetchone(),
                         ('INTENT',))
        self.assertEqual(plan.next_stake(20), 10)
        self.settle(plan, rid, -10)
        self.assertEqual(plan.next_stake(20), 30)


if __name__ == '__main__':
    unittest.main()
