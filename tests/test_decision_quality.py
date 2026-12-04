"""Quality/context uses point-in-time stream observations, not stored bars."""
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from signaldesk.decision_quality import assess_market, VERSION


CREATED = 90000.0  # Exact UTC M1/M5/M15 boundary.


class DecisionQualityTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)/'analysis.sqlite3'
        self.db = sqlite3.connect(self.path)
        self.addCleanup(self.db.close)
        self.db.executescript('''CREATE TABLE quotes(asset TEXT,ts REAL,price REAL,kind TEXT,received REAL,
            PRIMARY KEY(asset,ts));
            CREATE TABLE bars(asset TEXT,minute INTEGER,o REAL,h REAL,l REAL,c REAL);
        ''')

    def point(self, ts, price, *, kind='stream', received=None, asset='EURUSD'):
        self.db.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',
                        (asset,ts,price,kind,ts if received is None else received))

    def fill(self, minutes=30, *, created=CREATED,kind='stream', asset='EURUSD', base=100):
        for index in range(minutes):
            minute = int(created//60)*60-(minutes-index)*60
            self.point(minute+1,base+index*.01,kind=kind,received=minute+2,asset=asset)
            self.point(minute+59,base+index*.01+.006,kind=kind,received=minute+60,asset=asset)
        self.point(created,base+minutes*.01,kind=kind,received=created,asset=asset)

    def assess(self, *, created=CREATED,entry_ts=None,now=None,asset='EURUSD',direction='call'):
        return assess_market(self.db,asset,direction,created,created if entry_ts is None else entry_ts,
                             now=created+.5 if now is None else now)

    def test_full_stream_window_is_eligible_and_reports_explicit_features(self):
        self.fill()
        row = self.assess()
        self.assertTrue(row['eligible'])
        self.assertEqual(row['reason_codes'],[])
        f = row['features']
        self.assertEqual(f['version'],VERSION)
        self.assertEqual(f['consecutive_complete_m1'],30)
        self.assertAlmostEqual(f['median_prior20_body'],.006)
        self.assertAlmostEqual(f['median_prior20_range'],.006)
        self.assertAlmostEqual(f['body_ratio'],1)
        self.assertFalse(f['relative_impulse'])
        self.assertIsNotNone(f['atr14_price'])
        self.assertEqual(f['trends']['M1']['state'],'UP')
        self.assertEqual(f['trends']['M5']['state'],'UP')
        self.assertEqual(f['trends']['M15']['state'],'UP')
        self.assertEqual(f['regime'],'TREND')
        self.assertEqual(row['scenario']['setup'],'continuation')
        self.assertEqual(row['scenario']['valid_until'],CREATED+5)
        self.assertEqual(row['scenario']['expiry_ts'],CREATED+60)
        self.assertIsNone(row['scenario']['probability'])

    def test_ten_minutes_are_sufficient_with_unknown_optional_long_context(self):
        self.fill(minutes=10)
        row = self.assess()
        self.assertTrue(row['eligible'])
        f = row['features']
        self.assertTrue(f['trends']['M1']['available'])
        self.assertTrue(f['trends']['M5']['available'])
        self.assertEqual(f['trends']['M15']['state'],'UNKNOWN')
        self.assertFalse(f['relative_baseline_available'])
        self.assertIsNone(f['median_prior20_body'])
        self.assertIsNone(f['atr14_price'])
        self.assertFalse(f['relative_impulse'])

    def test_stored_bars_and_history_cannot_make_window_eligible(self):
        self.fill(kind='history')
        self.db.executemany('INSERT INTO bars VALUES (?,?,?,?,?,?)',
                            [('EURUSD',CREATED-i*60,1,2,.5,1.5) for i in range(1,31)])
        row = self.assess()
        self.assertFalse(row['eligible'])
        self.assertIn('NO_CLOSED_STREAM_HISTORY',row['reason_codes'])
        self.assertIn('ENTRY_STREAM_NOT_KNOWN',row['reason_codes'])
        self.assertEqual(row['features']['complete_m1_in_window'],0)
        self.assertGreater(row['features']['ignored_non_stream_rows'],0)

    def test_gap_in_required_ten_minutes_blocks_even_with_old_context(self):
        self.fill()
        minute = CREATED-4*60
        self.db.execute('DELETE FROM quotes WHERE ts>=? AND ts<?',(minute,minute+60))
        row = self.assess()
        self.assertFalse(row['eligible'])
        self.assertIn('M1_GAP',row['reason_codes'])
        self.assertIn(minute,row['features']['missing_m1_minutes'])

    def test_incomplete_minute_blocks_when_first_or_last_tick_missing(self):
        for edge in ('first','last'):
            with self.subTest(edge=edge):
                self.db.execute('DELETE FROM quotes')
                self.fill()
                ts = CREATED-60+(1 if edge=='first' else 59)
                self.db.execute('DELETE FROM quotes WHERE ts=?',(ts,))
                row = self.assess()
                self.assertFalse(row['eligible'])
                self.assertIn('INCOMPLETE_M1',row['reason_codes'])

    def test_backfill_received_after_decision_never_completes_closed_minute(self):
        self.fill()
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?',(CREATED+.25,CREATED-1))
        row = self.assess(now=CREATED+.5)
        self.assertFalse(row['eligible'])
        self.assertIn('INCOMPLETE_M1',row['reason_codes'])
        self.assertEqual(row['features']['closed_rows_received_after_decision'],1)

    def test_late_or_reversed_receipt_time_not_usable(self):
        for received in (CREATED+6,CREATED-2):
            with self.subTest(received=received):
                self.db.execute('DELETE FROM quotes')
                self.fill()
                self.db.execute('UPDATE quotes SET received=? WHERE ts=?',(received,CREATED-1))
                row = self.assess(now=CREATED+.5)
                self.assertFalse(row['eligible'])
                self.assertIn('INCOMPLETE_M1',row['reason_codes'])

    def test_entry_must_be_stream_known_at_decision_and_within_age(self):
        self.fill()
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?',(CREATED+.1,CREATED))
        row = self.assess()
        self.assertFalse(row['eligible'])
        self.assertIn('ENTRY_STREAM_NOT_KNOWN',row['reason_codes'])
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?',(CREATED,CREATED))
        row = self.assess(entry_ts=CREATED-60)
        self.assertIn('ENTRY_STREAM_NOT_KNOWN',row['reason_codes'])
        row = self.assess(now=CREATED+5.001)
        self.assertFalse(row['eligible'])
        self.assertIn('EXPIRED_DECISION',row['reason_codes'])

    def test_stale_entry_while_new_stream_fresh_is_blocked(self):
        self.fill()
        self.point(CREATED-5,100.1)
        row = self.assess(entry_ts=CREATED-5,now=CREATED+.1)
        self.assertFalse(row['eligible'])
        self.assertIn('STALE_ENTRY',row['reason_codes'])

    def test_invalid_future_inputs_fail_without_query(self):
        statements=[];self.db.set_trace_callback(statements.append)
        try:
            for options in ({'now':CREATED-1},{'entry_ts':CREATED+1},{'direction':'buy'},
                            {'created':float('nan')},{'asset':'AAPL'}):
                with self.subTest(options=options):
                    self.assertFalse(self.assess(**options)['eligible'])
            self.assertEqual(statements,[])
        finally:self.db.set_trace_callback(None)

    def test_future_ticks_do_not_override_valid_current_stream(self):
        self.fill()
        self.point(CREATED+2,1000,received=CREATED+2)
        row = self.assess(now=CREATED+.5)
        self.assertTrue(row['eligible'])
        self.assertEqual(row['features']['current_stream']['ts'],CREATED)

    def test_forming_bar_cannot_change_closed_features_or_mtf(self):
        self.fill()
        before = self.assess()
        self.point(CREATED+.25,120,received=CREATED+.25)
        after = self.assess(now=CREATED+.5)
        for key in ('closed_candle','body_ratio','range_ratio','atr14_price','trends'):
            self.assertEqual(before['features'][key],after['features'][key])

    def test_relative_impulse_requires_twenty_prior_complete_minutes(self):
        self.fill()
        last = CREATED-60
        self.db.execute('UPDATE quotes SET price=100.32 WHERE ts=?',(last+59,))
        row = self.assess(direction='put')
        self.assertTrue(row['eligible'])
        self.assertTrue(row['features']['relative_impulse'])
        self.assertAlmostEqual(row['features']['body_ratio'],5,places=7)
        self.assertEqual(row['scenario']['requested_direction'],'put')
        self.assertFalse(row['scenario']['direction_changed'])
        self.assertEqual(row['scenario']['setup'],'rebound')
        self.db.execute('DELETE FROM quotes WHERE ts=?',(CREATED-20*60+59,))
        row = self.assess(direction='put')
        self.assertTrue(row['eligible'])  # Older missing context does not break last ten.
        self.assertFalse(row['features']['relative_baseline_available'])
        self.assertFalse(row['features']['relative_impulse'])

    def test_quantitative_confirmation_and_invalidation_preserve_direction(self):
        self.fill()
        row = self.assess(direction='put')
        last = row['features']['closed_candle']
        self.assertEqual(row['scenario']['confirmation'],{'price':last['l'],'condition':'below'})
        self.assertEqual(row['scenario']['invalidation'],{'price':last['h'],'condition':'above'})
        self.assertFalse(row['scenario']['direction_changed'])

    def test_utc_multiframe_alignment_does_not_use_partial_fifteen_minute_bin(self):
        self.fill(created=CREATED+60)
        row = self.assess(created=CREATED+60)
        self.assertTrue(row['eligible'])
        self.assertTrue(row['features']['trends']['M5']['available'])
        self.assertEqual(row['features']['trends']['M15']['state'],'UNKNOWN')
        self.assertEqual(row['features']['last_closed_minute'],CREATED)

    def test_zero_body_baseline_produces_no_infinite_ratio(self):
        self.fill()
        self.db.execute('UPDATE quotes SET price=100 WHERE ts<?',(CREATED,))
        row = self.assess()
        self.assertTrue(row['eligible'])
        self.assertIsNone(row['features']['body_ratio'])
        self.assertIsNone(row['features']['range_ratio'])
        self.assertEqual(row['features']['regime'],'RANGE')
        json.dumps(row,allow_nan=False)

    def test_one_read_query_and_no_mutation(self):
        self.fill();self.db.commit()
        before=hashlib.sha256(self.path.read_bytes()).hexdigest()
        reader=sqlite3.connect(self.path.as_uri()+'?mode=ro',uri=True)
        self.addCleanup(reader.close)
        reader.execute('PRAGMA query_only=ON')
        statements=[];reader.set_trace_callback(statements.append)
        row=assess_market(reader,'EURUSD','call',CREATED,CREATED,now=CREATED+.5)
        self.assertTrue(row['eligible'])
        self.assertEqual(reader.total_changes,0)
        self.assertEqual(len(statements),1)
        self.assertTrue(statements[0].lstrip().upper().startswith(('SELECT','WITH')))
        self.assertEqual(hashlib.sha256(self.path.read_bytes()).hexdigest(),before)

    def test_missing_schema_fails_closed(self):
        empty=sqlite3.connect(':memory:');self.addCleanup(empty.close)
        row=assess_market(empty,'EURUSD','call',CREATED,CREATED,now=CREATED)
        self.assertFalse(row['eligible'])
        self.assertIn('MISSING_QUOTES_SCHEMA',row['reason_codes'])


if __name__=='__main__':unittest.main()
