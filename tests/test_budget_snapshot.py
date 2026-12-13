"""As-of risk accounting is read only and never authorizes broker execution."""
from contextlib import closing
import contextlib
import hashlib
import io
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from signaldesk import budget


NOW=1767787200.0
SCHEMA='''CREATE TABLE demo_orders(request_id INTEGER PRIMARY KEY,status TEXT,amount REAL,
    created REAL,profit REAL,closed REAL,conflict_reasons TEXT);
    CREATE TABLE quotes(asset TEXT,ts REAL,price REAL);'''


class BudgetSnapshotTests(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:');self.addCleanup(self.db.close)
        self.db.executescript(SCHEMA)

    def order(self,status='CLOSED',amount=1,profit=.92,created=NOW-600,closed=NOW-540,conflicts=None):
        self.db.execute('INSERT INTO demo_orders(status,amount,created,profit,closed,conflict_reasons) '
                        'VALUES (?,?,?,?,?,?)',(status,amount,created,profit,closed,conflicts))

    def check(self,**kwargs):
        return budget.analyze(self.db,NOW,base_stake=1,next_stake=1,**kwargs)

    def test_unknown_twentyseven_and_open_nine_are_not_free_budget(self):
        self.order();self.order('UNKNOWN',27,None,closed=None);self.order('OPEN',9,None,closed=None)
        result=self.check()
        self.assertEqual(result['today']['net'],.92)
        self.assertEqual(result['unresolved']['known_stake_virtual'],36)
        self.assertEqual(result['unresolved']['total_reserved_virtual'],36)
        self.assertFalse(result['next_stake']['allowed'])
        self.assertEqual(result['next_stake']['room'],0)
        self.assertIn('UNRESOLVED_OUTCOME',result['reason_codes'])
        self.assertIn('UNKNOWN',budget.render_table(result))

    def test_known_unknown_outcome_blocks_even_when_stake_fits(self):
        for status in ('UNKNOWN','CLOSED_CONFLICT','mystery',None,'CLOSED'):
            with self.subTest(status=status):
                self.db.execute('DELETE FROM demo_orders');self.order()
                self.order(status,1,None,closed=None)
                result=self.check()
                self.assertEqual(result['next_stake']['room'],19)
                self.assertFalse(result['next_stake']['allowed'])
                self.assertEqual(result['unresolved']['unknown_outcome_orders'],1)

    def test_missing_or_conflicting_amount_is_unknown_not_zero(self):
        for amount,conflicts in ((None,None),(0,None),(-1,None),(float('inf'),None),
                                 ('not-number',None),(3,'["amount_copy_conflict"]'),
                                 (3,'broken-json')):
            with self.subTest(amount=amount,conflicts=conflicts):
                self.db.execute('DELETE FROM demo_orders');self.order()
                self.order('OPEN',amount,None,closed=None,conflicts=conflicts)
                result=self.check()
                self.assertFalse(result['next_stake']['allowed'])
                self.assertIsNone(result['next_stake']['room'])
                self.assertIsNone(result['open_amount'])
                self.assertIsNone(result['unresolved']['total_reserved_virtual'])
                self.assertEqual(result['unresolved']['unknown_stake_orders'],1)
                json.dumps(result,allow_nan=False)

    def test_open_intent_reservations_fit_exactly_without_authorizing_execution(self):
        self.order();self.order('OPEN',3,None,closed=None);self.order('INTENT',9,None,closed=None)
        exact=budget.analyze(self.db,NOW,base_stake=1,next_stake=8)
        self.assertEqual(exact['next_stake']['room'],8)
        self.assertTrue(exact['next_stake']['allowed'])
        self.assertTrue(exact['next_stake']['execution_guards_still_required'])
        self.assertEqual(exact['next_stake']['scope'],'budget_only_not_order_authorization')
        self.assertFalse(budget.analyze(self.db,NOW,base_stake=1,next_stake=8.01)['next_stake']['allowed'])

    def test_empty_and_future_only_sources_never_allow_a_next_stake(self):
        empty=self.check()
        self.assertEqual(empty['status'],'NO_DATA')
        self.assertFalse(empty['next_stake']['allowed'])
        self.order(amount=.001,profit=999,created=NOW+60,closed=NOW+120)
        self.order('UNKNOWN',999,None,created=NOW+1,closed=None)
        result=self.check()
        self.assertEqual(result['coverage']['future_orders_excluded'],2)
        self.assertEqual(result['unresolved']['orders'],0)
        self.assertEqual(result['today']['closed'],0)
        self.assertFalse(result['next_stake']['allowed'])
        self.assertEqual(result['base_stake'],1)

    def test_future_and_unproved_closes_are_unresolved_not_cash(self):
        for created,closed in ((NOW-600,NOW+1),(NOW-600,None),(NOW-600,NOW-700),(None,NOW-540)):
            with self.subTest(created=created,closed=closed):
                self.db.execute('DELETE FROM demo_orders');self.order()
                self.order(amount=3,profit=999,created=created,closed=closed)
                result=self.check()
                self.assertEqual(result['today']['net'],.92)
                self.assertEqual(result['today']['closed'],1)
                self.assertEqual(result['unresolved']['known_stake_virtual'],3)
                self.assertFalse(result['next_stake']['allowed'])

    def test_inferred_base_is_descriptive_and_cannot_authorize(self):
        self.order(amount=3,profit=2.76)
        self.order(amount=.001,created=NOW+60,closed=NOW+120)
        result=budget.analyze(self.db,NOW,next_stake=1)
        self.assertEqual(result['base_stake'],3)
        self.assertEqual(result['base_stake_source'],'descriptive_min_closed_stake')
        self.assertFalse(result['next_stake']['allowed'])
        self.assertIn('BASE_STAKE_DESCRIPTIVE_ONLY',result['reason_codes'])
        self.assertTrue(self.check()['next_stake']['allowed'])

    def test_saved_current_base_is_not_a_retroactive_order_profile(self):
        self.order(amount=3,profit=2.76)
        self.db.execute('CREATE TABLE staking_state(id INTEGER,base_stake INTEGER)')
        self.db.execute('INSERT INTO staking_state VALUES(1,1)')
        result=budget.analyze(self.db,NOW,next_stake=1)
        self.assertEqual(result['base_stake'],1)
        self.assertEqual(result['base_stake_source'],'saved_staking_state')
        self.assertEqual(result['base_stake_scope'],'current_budget_limits_not_historical_order_profiles')
        self.assertTrue(result['next_stake']['allowed'])
        self.db.execute('UPDATE staking_state SET base_stake=99')
        invalid=budget.analyze(self.db,NOW,next_stake=1)
        self.assertFalse(invalid['next_stake']['allowed'])
        self.assertIn('SOURCE_BASE_STAKE_INVALID',invalid['reason_codes'])

    def test_profit_cannot_finance_a_stake_above_the_original_limit(self):
        self.order(profit=1000)
        self.order('INTENT',19,None,closed=None)
        result=budget.analyze(self.db,NOW,base_stake=1,next_stake=2)
        self.assertEqual(result['today']['remaining'],20)
        self.assertEqual(result['next_stake']['room'],1)
        self.assertFalse(result['next_stake']['allowed'])

    def test_invalid_risk_metadata_cannot_increase_room(self):
        valid=budget._empty_risk()
        for field,value in (('known_stake_virtual',-100),('orders',True),('unknown_outcome_orders',1),
                            ('status_counts',{'UNKNOWN':1})):
            with self.subTest(field=field):
                risk=dict(valid,**{field:value})
                with self.assertRaises(ValueError):
                    budget.evaluate([(NOW-1,1,.92)],NOW,base_stake=1,next_stake=1,unresolved=risk)

    def test_amount_conflict_reason_is_unknown_even_on_closed_row(self):
        self.db.execute('ALTER TABLE demo_orders ADD COLUMN reason TEXT')
        self.order()
        self.db.execute("UPDATE demo_orders SET reason='AMOUNT_COPY_CONFLICT'")
        result=self.check()
        self.assertFalse(result['next_stake']['allowed'])
        self.assertIsNone(result['unresolved']['total_reserved_virtual'])
        self.assertEqual(result['today']['closed'],0)

    def test_cli_unknown_outcome_returns_stop_and_empty_never_says_allowed(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'analysis.sqlite3'
            with closing(sqlite3.connect(path)) as writer:
                writer.executescript(SCHEMA)
                writer.execute("INSERT INTO demo_orders VALUES(1,'UNKNOWN',1,?,NULL,NULL,NULL)",(NOW-60,))
                writer.commit()
            output=io.StringIO()
            with contextlib.redirect_stdout(output):
                code=budget.main(['--folder',directory,'--now',str(NOW),'--base-stake','1','--next-stake','1'])
            self.assertEqual(code,3)
            self.assertFalse(json.loads(output.getvalue())['next_stake']['allowed'])
            with closing(sqlite3.connect(path)) as writer:
                writer.execute('DELETE FROM demo_orders');writer.commit()
            output=io.StringIO()
            with contextlib.redirect_stdout(output):
                code=budget.main(['--folder',directory,'--now',str(NOW),'--base-stake','1','--next-stake','1'])
            self.assertEqual(code,0)
            self.assertEqual(json.loads(output.getvalue())['status'],'NO_DATA')
            self.assertFalse(json.loads(output.getvalue())['next_stake']['allowed'])

    def test_confirmed_rejection_reserves_nothing_and_tie_creates_no_income(self):
        self.order(profit=0)
        self.order('REJECTED',999,None,closed=None)
        result=self.check()
        self.assertEqual(result['today']['net'],0)
        self.assertEqual(result['today']['remaining'],20)
        self.assertEqual(result['unresolved']['orders'],0)
        self.assertTrue(result['next_stake']['allowed'])

    def test_readonly_snapshot_never_reads_quotes_or_changes_the_source(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'analysis.sqlite3'
            with closing(sqlite3.connect(path)) as writer:
                writer.executescript(SCHEMA)
                writer.execute("INSERT INTO demo_orders VALUES(1,'CLOSED',1,?,.92,?,NULL)",(NOW-600,NOW-540))
                writer.commit()
            before=hashlib.sha256(path.read_bytes()).hexdigest()
            with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)) as reader:
                reader.set_authorizer(lambda action,table,*_:sqlite3.SQLITE_DENY
                    if action==sqlite3.SQLITE_READ and table=='quotes' else sqlite3.SQLITE_OK)
                reader.execute('BEGIN')
                result=budget.analyze(reader,NOW,base_stake=1,next_stake=1)
                self.assertTrue(result['next_stake']['allowed'])
            self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(),before)


if __name__=='__main__':unittest.main()
