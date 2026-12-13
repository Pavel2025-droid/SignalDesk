"""Variable-payout diagnostics must never turn a descriptive rate gap into an edge."""
import sqlite3
import unittest

from signaldesk.model_validation import MODEL
from signaldesk.payout_history import realized_by_payout


class PayoutInterpretationTests(unittest.TestCase):
    def test_positive_rate_gap_with_negative_return_is_explicitly_descriptive(self):
        db=sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.executescript('''CREATE TABLE predictions(asset TEXT,created REAL,model TEXT,status TEXT,outcome TEXT);
            CREATE TABLE asset_payout_events(asset TEXT,ts REAL,payout REAL,available INTEGER);''')
        for index in range(100):
            won=index<65
            db.execute('INSERT INTO predictions VALUES (?,?,?,?,?)',('EURUSD_otc',index+1,MODEL,'CLOSED','WIN' if won else 'LOSS'))
            db.execute('INSERT INTO asset_payout_events VALUES (?,?,?,1)',('EURUSD_otc',index+1,50 if won else 100))
        result=realized_by_payout(db)
        self.assertGreater(result['win_rate_minus_required'],0)
        self.assertAlmostEqual(result['realized_return_per_stake'],-.025)
        self.assertFalse(result['win_rate_minus_required_is_profitability_test'])
        self.assertEqual(result['label_evidence'],'stored_labels_not_independently_replayed')
        self.assertFalse(result['executed_trade_profit'])


if __name__=='__main__':unittest.main()
