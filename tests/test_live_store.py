import sqlite3
import unittest
from unittest.mock import patch
from signaldesk import core
from signaldesk.live_store import LiveStore, LIVE_PREFIX, SOURCE, feed_is_fresh


class LiveStoreTests(unittest.TestCase):
    def setUp(self):
        self.db = core.connect(':memory:')
        self.addCleanup(self.db.close)
        self.store = LiveStore(self.db, limit=5)

    def q(self, ts, price, kind='stream', asset='EURUSD_otc'):
        return {'asset':asset,'ts':ts,'price':price,'kind':kind}

    def test_subsecond_extremes_and_out_of_order_history(self):
        self.store.add([self.q(1000.9, 1.2),self.q(1000.5, 1.4),self.q(1000.1, 1.1)], 1001)
        self.store.add([self.q(1000.9, 9, 'history')],1001)
        candles, last = self.store.chart(LIVE_PREFIX+'EURUSD_otc')
        c = candles[0]
        self.assertEqual((c.open,c.high,c.low,c.close,c.observations),(1.1,1.4,1.1,1.2,3))
        self.assertEqual(last,(1000.9,1.2))
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM ticks').fetchone()[0],0)

    def test_live_can_replace_same_timestamp_history_but_not_reverse(self):
        self.store.add([self.q(1000,1,'history')],1001)
        self.store.add([self.q(1000,2)],1001)
        self.store.add([self.q(1000,3,'history')],1001)
        self.assertEqual(self.store.chart(LIVE_PREFIX+'EURUSD_otc')[1], (1000,2))

    def test_retention_deduplicates_and_keeps_newest(self):
        self.store.add([self.q(t,1) for t in range(1000,1010)],1010)
        self.store.add([self.q(1001,9,'history')],1010)
        self.assertEqual(self.db.execute('SELECT COUNT(*),MIN(ts) FROM live_quotes').fetchone(),(5,1005))

    def test_invalid_batch_does_not_partially_insert(self):
        with self.assertRaises(ValueError):
            self.store.add([self.q(1000,1),self.q(1000.1,float('nan'))],1001)
        self.assertEqual(self.store.assets(),[])
        with self.assertRaises(ValueError): self.store.add([self.q(2000,1)],1000)

    def test_receipt_time_must_be_finite_and_none_uses_the_local_clock(self):
        for received in (float('inf'),float('-inf'),float('nan'),True,'1001',10**1000):
            with self.subTest(received=received),self.assertRaises(ValueError):
                self.store.add([self.q(1000,1.1)],received)
            self.assertEqual(self.db.execute('SELECT COUNT(*) FROM live_quotes').fetchone(),(0,))
            self.assertEqual(self.store.assets(),[])
        with patch('signaldesk.live_store.time.time',return_value=1001):
            self.store.add([self.q(1000,1.1)],None)
        self.assertEqual(self.db.execute('SELECT received_at FROM live_quotes').fetchone(),(1001,))

    def test_history_or_disconnect_cannot_look_fresh(self):
        for state in ('waiting','stopped','reconnecting','auth_required'):
            self.assertFalse(feed_is_fresh(state,1000,10,utc=1001,monotonic=11))
        self.assertTrue(feed_is_fresh('live',1000,10,utc=1001,monotonic=11))
        self.assertFalse(feed_is_fresh('live',1000,10,utc=1001,monotonic=21))
        self.assertFalse(feed_is_fresh('live',900,10,utc=1001,monotonic=11))

    def test_source_timestamp_is_preserved_separately_from_utc(self):
        quote = self.q(1000.125,1.1)
        quote['raw_ts'] = 8200.125
        self.store.add([quote],1001)
        self.assertEqual(self.db.execute('SELECT ts,raw_ts FROM live_quotes').fetchone(),(1000.125,8200.125))

    def test_interleaved_assets_have_independent_subsecond_ohlc(self):
        self.store.add([
            self.q(1000.1,1.1,asset='EURUSD'),
            self.q(1000.1,101,asset='#AAPL_otc'),
            self.q(1000.9,1.2,asset='EURUSD'),
            self.q(1000.5,99,asset='#AAPL_otc'),
            self.q(1000.9,103,asset='#AAPL_otc'),
        ],1001)
        eur,eur_last=self.store.chart(LIVE_PREFIX+'EURUSD')
        aapl,aapl_last=self.store.chart(LIVE_PREFIX+'#AAPL_otc')
        self.assertEqual((eur[0].open,eur[0].high,eur[0].low,eur[0].close,eur[0].observations),
                         (1.1,1.2,1.1,1.2,2))
        self.assertEqual((aapl[0].open,aapl[0].high,aapl[0].low,aapl[0].close,aapl[0].observations),
                         (101,103,99,103,3))
        self.assertEqual(eur_last,(1000.9,1.2))
        self.assertEqual(aapl_last,(1000.9,103))
        self.assertEqual(self.store.assets(),[LIVE_PREFIX+'#AAPL_otc',LIVE_PREFIX+'EURUSD'])

    def test_retention_is_per_asset_and_late_history_is_scoped(self):
        self.store.add([self.q(t,1,asset='EURUSD') for t in range(1000,1010)] +
                       [self.q(t,100,asset='#AAPL') for t in range(1000,1003)],1010)
        self.store.add([self.q(1009,9,'history','EURUSD'),
                        self.q(1002,999,'history','#AAPL')],1010)
        self.assertEqual(self.db.execute('SELECT asset,COUNT(*),MIN(ts) FROM live_quotes '
                                        'GROUP BY asset ORDER BY asset').fetchall(),
                         [('#AAPL',3,1000),('EURUSD',5,1005)])
        self.assertEqual(self.store.chart(LIVE_PREFIX+'EURUSD')[1],(1009,1))
        self.assertEqual(self.store.chart(LIVE_PREFIX+'#AAPL')[1],(1002,100))

    def test_csv_and_foreign_source_rows_are_not_live_prices_or_pruned(self):
        self.db.execute('INSERT INTO ticks VALUES (?,?,?,?)',('EURUSD',1500,7,'csv'))
        self.db.executemany('INSERT INTO live_quotes VALUES (?,?,?,?,?,?,?)',[
            ('EURUSD',1500,8,'history',1501,'foreign.example',1500),
            ('FOREIGN_ONLY',1500,8,'history',1501,'foreign.example',1500),
        ])
        self.db.commit()
        self.store.add([self.q(t,1,asset='EURUSD') for t in range(1000,1010)],1010)
        self.assertEqual(self.store.assets(),[LIVE_PREFIX+'EURUSD'])
        self.assertEqual(self.store.chart(LIVE_PREFIX+'EURUSD')[1],(1009,1))
        self.assertEqual(self.store.chart(LIVE_PREFIX+'FOREIGN_ONLY'),([],None))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM live_quotes WHERE source='foreign.example'")
                         .fetchone()[0],2)
        self.assertEqual(self.db.execute('SELECT price FROM ticks').fetchone()[0],7)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM live_quotes WHERE source=?',(SOURCE,))
                         .fetchone()[0],5)

    def test_invalid_asset_rejects_entire_batch(self):
        for asset in ('',None,True,'#','##AAPL','EUR/USD','A'*81,'bad\nasset','../EURUSD',
                      'EURUSD;DROP TABLE live_quotes'):
            with self.subTest(asset=asset),self.assertRaises(ValueError):
                self.store.add([self.q(1000,1,asset='EURUSD'),self.q(1001,2,asset=asset)],1002)
            self.assertEqual(self.store.assets(),[])

    def test_catalog_cache_loads_existing_assets_after_restart(self):
        self.store.add([self.q(1000,1,asset='EURUSD'),self.q(1000,99,asset='#AAPL')],1001)
        self.db.execute('INSERT INTO live_quotes VALUES (?,?,?,?,?,?,?)',
                        ('FOREIGN_ONLY',1000,8,'history',1001,'foreign.example',1000))
        self.db.commit()
        restarted = LiveStore(self.db,limit=5)
        self.assertEqual(restarted.assets(),[LIVE_PREFIX+'#AAPL',LIVE_PREFIX+'EURUSD'])

    def test_catalog_reads_are_cached_and_new_commits_extend_cache(self):
        self.store.add([self.q(1000,1,asset='EURUSD')],1001)
        self.store.add([self.q(1000,99,asset='#AAPL')],1001)
        statements = []
        self.db.set_trace_callback(statements.append)
        try:
            expected = [LIVE_PREFIX+'#AAPL',LIVE_PREFIX+'EURUSD']
            self.assertEqual(self.store.assets(),expected)
            returned = self.store.assets()
            returned.clear()
            self.assertEqual(self.store.assets(),expected)
        finally:
            self.db.set_trace_callback(None)
        self.assertEqual(statements,[])

    def test_catalog_is_not_updated_when_database_transaction_rolls_back(self):
        self.db.execute("CREATE TRIGGER reject_gbp BEFORE INSERT ON live_quotes "
                        "WHEN NEW.asset='GBPUSD' BEGIN SELECT RAISE(ABORT,'reject'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.add([self.q(1000,1,asset='EURUSD'),self.q(1000,2,asset='GBPUSD')],1001)
        self.assertEqual(self.store.assets(),[])
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM live_quotes').fetchone()[0],0)

    def test_duplicates_and_history_replacement_do_not_inflate_retention_counts(self):
        self.store.add([self.q(t,t,'history',asset='EURUSD') for t in range(1000,1005)],1005)
        self.store.add([self.q(1004,8,asset='EURUSD')]*20,1005)
        self.store.add([self.q(1003,9,'history',asset='EURUSD')]*20,1005)
        self.assertEqual(self.store._counts['EURUSD'],5)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM live_quotes').fetchone()[0],5)
        self.assertEqual(self.store.chart(LIVE_PREFIX+'EURUSD')[1],(1004,8))
        self.store.add([self.q(1005,10,asset='EURUSD')],1006)
        self.assertEqual(self.store._counts['EURUSD'],5)
        self.assertEqual(self.db.execute('SELECT MIN(ts),MAX(ts),COUNT(*) FROM live_quotes').fetchone(),
                         (1001,1005,5))

    def test_counts_load_on_restart_and_prune_only_new_overflow(self):
        self.store.add([self.q(t,t,asset='EURUSD') for t in range(1000,1005)],1005)
        restarted = LiveStore(self.db,limit=5)
        restarted.add([self.q(1005,10,asset='EURUSD'),self.q(1006,11,asset='EURUSD')],1007)
        self.assertEqual(restarted._counts['EURUSD'],5)
        self.assertEqual(self.db.execute('SELECT MIN(ts),MAX(ts),COUNT(*) FROM live_quotes').fetchone(),
                         (1002,1006,5))

    def test_foreign_source_collision_is_not_counted_or_replaced(self):
        self.db.execute('INSERT INTO live_quotes VALUES (?,?,?,?,?,?,?)',
                        ('EURUSD',1000,99,'history',1001,'foreign.example',1000))
        self.db.commit()
        self.store.add([self.q(1000,1,asset='EURUSD')],1001)
        self.assertEqual(self.store.assets(),[])
        self.assertEqual(self.store._counts['EURUSD'],0)
        self.assertEqual(self.db.execute('SELECT price,source FROM live_quotes').fetchone(),
                         (99,'foreign.example'))

    def test_rollback_preserves_counts_for_existing_assets(self):
        self.store.add([self.q(t,t,asset='EURUSD') for t in range(1000,1005)],1005)
        self.db.execute("CREATE TRIGGER reject_gbp BEFORE INSERT ON live_quotes "
                        "WHEN NEW.asset='GBPUSD' BEGIN SELECT RAISE(ABORT,'reject'); END")
        original_counts = self.store._counts.copy()
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.add([self.q(1005,10,asset='EURUSD'),self.q(1005,2,asset='GBPUSD')],1006)
        self.assertEqual(self.store._counts,original_counts)
        self.assertEqual(self.db.execute('SELECT MIN(ts),MAX(ts),COUNT(*) FROM live_quotes').fetchone(),
                         (1000,1004,5))


if __name__=='__main__': unittest.main()
