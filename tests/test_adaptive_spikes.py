"""Stream-only adaptive impulse observations; no HTTP or trading operations."""
from decimal import Decimal
import hashlib
import json
import sqlite3
import unittest

from signaldesk.adaptive_spikes import AdaptiveSpikeDetector, MAX_CACHE_ENTRIES, VERSION


MINUTE = 90000
ASSET = 'USDJPY_otc'


class AdaptiveSpikeTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.executescript('''
            CREATE TABLE quotes(asset TEXT,ts REAL,price REAL,kind TEXT,received REAL,
                                PRIMARY KEY(asset,ts));
            CREATE TABLE bars(asset TEXT,minute INTEGER,o REAL,h REAL,l REAL,c REAL,
                              first_ts REAL,last_ts REAL,n INTEGER);
        ''')
        self.detector = AdaptiveSpikeDetector()

    def point(self, ts, price, *, received=None, kind='stream', asset=ASSET):
        self.db.execute('INSERT OR REPLACE INTO quotes VALUES (?,?,?,?,?)',
                        (asset,ts,float(price),kind,ts if received is None else received))

    def baseline(self, *, end=MINUTE, count=20, body='0.0135', kind='stream', skip=None):
        for minute in range(end-count*60,end,60):
            if minute==skip:
                continue
            self.point(minute+1,159,kind=kind,received=minute+2)
            self.point(minute+59,Decimal('159')+Decimal(body),kind=kind,received=minute+60)

    def forming(self, *, body='0.075', opened='159.488', at=40, kind='stream', received=None):
        self.point(MINUTE+1,opened,kind=kind)
        self.point(MINUTE+at,Decimal(opened)+Decimal(body),kind=kind,received=received)

    def detect(self, now=MINUTE+40, *, source='source-A', asset=ASSET, detector=None):
        return (detector or self.detector).detect(self.db,asset,now,source)

    def test_screenshot_sized_move_is_relative_despite_being_below_point_two(self):
        self.baseline();self.forming()
        row = self.detect()
        self.assertIsNotNone(row)
        self.assertEqual(row['threshold_type'],'relative')
        self.assertAlmostEqual(row['body'],.075)
        self.assertAlmostEqual(row['range'],.075)
        self.assertAlmostEqual(row['body_ratio'],.075/.0135)
        self.assertEqual(row['baseline_n'],20)
        self.assertTrue(row['baseline_complete'])
        self.assertTrue(row['forming'])
        self.assertEqual(row['minute'],MINUTE)
        self.assertEqual(row['direction'],'up')
        self.assertEqual(row['marker'],'🟢🟢🟢')
        self.assertEqual(row['rule_version'],VERSION)
        json.dumps(row,allow_nan=False)

    def test_relative_threshold_three_is_inclusive(self):
        self.baseline();self.forming(body='0.0405')
        row = self.detect()
        self.assertIsNotNone(row)
        self.assertEqual(row['body_ratio'],3.0)
        self.assertEqual(row['threshold_type'],'relative')

    def test_below_relative_threshold_is_not_a_spike(self):
        self.baseline();self.forming(body='0.0404')
        self.assertIsNone(self.detect())

    def test_absolute_threshold_is_strict_and_does_not_require_twenty_minutes(self):
        self.forming(body='0.200')
        self.assertIsNone(self.detect())
        self.forming(body='0.200001')
        row = self.detect()
        self.assertEqual(row['threshold_type'],'absolute')
        self.assertEqual(row['baseline_n'],0)
        self.assertFalse(row['baseline_complete'])
        self.assertIsNone(row['body_ratio'])

    def test_both_thresholds_and_red_direction(self):
        self.baseline();self.forming(body='-0.250')
        row = self.detect()
        self.assertEqual(row['threshold_type'],'both')
        self.assertEqual(row['direction'],'down')
        self.assertEqual(row['marker'],'🔴🔴🔴')
        self.assertEqual(row['body'],-.25)

    def test_wick_range_can_trigger_relative_and_doji_is_explicitly_mixed(self):
        self.baseline();self.forming(body='0')
        self.point(MINUTE+20,Decimal('159.488')+Decimal('0.070'))
        row = self.detect()
        self.assertEqual(row['body_ratio'],0)
        self.assertGreater(row['range_ratio'],3)
        self.assertEqual(row['direction'],'mixed')
        self.assertEqual(row['marker'],'⚠️')

    def test_history_current_and_stored_bars_cannot_create_live_observation(self):
        self.baseline();self.forming(body='.5',kind='history')
        self.db.execute('INSERT INTO bars VALUES (?,?,?,?,?,?,?,?,?)',
                        (ASSET,MINUTE,159,170,150,169,MINUTE+1,MINUTE+40,100))
        self.assertIsNone(self.detect())

    def test_history_baseline_is_not_relative_context(self):
        self.baseline(kind='history');self.forming()
        self.assertIsNone(self.detect())
        self.forming(body='.25')
        row = self.detect()
        self.assertEqual(row['threshold_type'],'absolute')
        self.assertEqual(row['baseline_n'],0)

    def test_missing_baseline_minute_blocks_relative_but_preserves_absolute(self):
        self.baseline(skip=MINUTE-7*60);self.forming()
        self.assertIsNone(self.detect())
        self.forming(body='.25')
        row = self.detect()
        self.assertEqual(row['threshold_type'],'absolute')
        self.assertEqual(row['baseline_n'],19)
        self.assertFalse(row['baseline_complete'])

    def test_incomplete_baseline_minute_does_not_count_as_complete(self):
        self.baseline();self.forming()
        self.db.execute('DELETE FROM quotes WHERE ts=?',(MINUTE-4*60+59,))
        self.assertIsNone(self.detect())
        cached = next(iter(self.detector.cache.values()))
        self.assertEqual(cached['n'],19)
        self.assertFalse(cached['complete'])

    def test_baseline_future_receipt_excluded_until_known(self):
        self.baseline();self.forming(at=2)
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?',(MINUTE+3,MINUTE-1))
        self.assertIsNone(self.detect(MINUTE+2))
        self.point(MINUTE+4,'159.563')
        row = self.detect(MINUTE+4)
        self.assertIsNotNone(row)
        self.assertEqual(row['baseline_n'],20)

    def test_future_current_tick_cannot_inflate_present_range(self):
        self.baseline();self.forming(body='.001')
        self.point(MINUTE+41,'160.000')
        self.assertIsNone(self.detect(MINUTE+40))

    def test_future_received_current_tick_is_not_yet_known(self):
        self.baseline();self.forming(received=MINUTE+41)
        self.assertIsNone(self.detect(MINUTE+40))
        self.assertIsNotNone(self.detect(MINUTE+42))

    def test_late_and_reversed_receipts_rejected(self):
        for received in (MINUTE+39,MINUTE+46):
            with self.subTest(received=received):
                self.db.execute('DELETE FROM quotes')
                self.baseline();self.forming(received=received)
                self.assertIsNone(self.detect(MINUTE+46))

    def test_current_stream_age_five_is_inclusive(self):
        self.baseline();self.forming()
        self.assertIsNotNone(self.detect(MINUTE+45))
        self.assertIsNone(self.detect(MINUTE+45.001))

    def test_previous_close_only_in_first_five_seconds_with_new_fresh_stream(self):
        self.baseline(count=21)
        target = MINUTE-60
        self.point(target+59,'159.075',received=MINUTE)
        self.point(MINUTE+1,'159.075')
        row = self.detect(MINUTE+2)
        self.assertIsNotNone(row)
        self.assertFalse(row['forming'])
        self.assertEqual(row['minute'],target)
        self.assertEqual(row['baseline_n'],20)
        self.assertAlmostEqual(row['body_ratio'],.075/.0135)
        self.assertIsNotNone(self.detect(MINUTE+5))
        self.assertIsNone(self.detect(MINUTE+5.001))

    def test_previous_close_requires_fresh_current_minute_stream(self):
        self.baseline(count=21)
        self.point(MINUTE-1,'159.300',received=MINUTE)
        self.assertIsNone(self.detect(MINUTE+2))

    def test_previous_close_requires_beginning_and_end_of_minute(self):
        for missing in ('first','last'):
            with self.subTest(missing=missing):
                self.db.execute('DELETE FROM quotes')
                self.baseline(count=21)
                target=MINUTE-60
                self.db.execute('DELETE FROM quotes WHERE ts>=? AND ts<?',(target,MINUTE))
                self.point(target+(11 if missing=='first' else 1),'159.000')
                self.point(target+(59 if missing=='first' else 49),'159.300')
                self.point(MINUTE+1,'159.300')
                self.assertIsNone(self.detect(MINUTE+2,detector=AdaptiveSpikeDetector()))

    def test_zero_baseline_does_not_generate_infinite_ratios(self):
        self.baseline(body='0');self.forming()
        self.assertIsNone(self.detect())
        self.forming(body='.25')
        row = self.detect()
        self.assertEqual(row['threshold_type'],'absolute')
        self.assertIsNone(row['body_ratio'])
        self.assertIsNone(row['range_ratio'])
        json.dumps(row,allow_nan=False)

    def test_complete_baseline_cached_but_current_candle_read_again(self):
        self.baseline();self.forming()
        statements=[];self.db.set_trace_callback(statements.append)
        try:
            first=self.detect()
            first_queries=len(statements)
            self.point(MINUTE+41,'159.568')
            statements.clear()
            second=self.detect(MINUTE+41)
            self.assertEqual(first_queries,2)
            self.assertEqual(len(statements),1)
            self.assertEqual(first['baseline_as_of'],second['baseline_as_of'])
            self.assertGreater(second['body'],first['body'])
        finally:self.db.set_trace_callback(None)

    def test_incomplete_cache_remains_incomplete_and_is_retried(self):
        absent=MINUTE-7*60
        self.baseline(skip=absent);self.forming()
        self.assertIsNone(self.detect())
        self.assertFalse(next(iter(self.detector.cache.values()))['complete'])
        self.point(absent+1,159);self.point(absent+59,'159.0135')
        self.point(MINUTE+42,'159.563')
        row=self.detect(MINUTE+42)
        self.assertIsNotNone(row)
        self.assertTrue(row['baseline_complete'])

    def test_clock_rollback_does_not_reuse_future_baseline(self):
        self.baseline();self.forming()
        first=self.detect()
        self.point(MINUTE+39,'159.563')
        second=self.detect(MINUTE+39)
        self.assertGreater(first['baseline_as_of'],second['baseline_as_of'])
        self.assertEqual(second['baseline_as_of'],MINUTE+39)

    def test_restart_and_source_identity_do_not_reuse_other_baseline(self):
        self.baseline();self.forming()
        self.assertIsNotNone(self.detect(source='source-A'))
        self.db.execute('UPDATE quotes SET price=159.030 WHERE ts<? AND CAST(ts AS INTEGER)%60=59',(MINUTE,))
        self.assertIsNone(self.detect(source='source-B'))
        self.assertIsNone(self.detect(detector=AdaptiveSpikeDetector()))

    def test_baseline_cache_is_bounded(self):
        self.baseline();self.forming()
        for number in range(MAX_CACHE_ENTRIES+1):
            self.assertIsNotNone(self.detect(source='source-'+str(number)))
        self.assertEqual(len(self.detector.cache),MAX_CACHE_ENTRIES)
        self.assertNotIn(('source-0',ASSET,MINUTE,VERSION),self.detector.cache)

    def test_readonly_no_mutation_and_invalid_inputs_do_not_query(self):
        self.baseline();self.forming();self.db.commit()
        before=hashlib.sha256(self.db.serialize()).hexdigest()
        changes=self.db.total_changes
        self.db.execute('PRAGMA query_only=ON')
        self.assertIsNotNone(self.detect())
        self.assertEqual(changes,self.db.total_changes)
        self.assertEqual(hashlib.sha256(self.db.serialize()).hexdigest(),before)
        statements=[];self.db.set_trace_callback(statements.append)
        try:
            for now,asset,source in ((float('nan'),ASSET,'source'),(True,ASSET,'source'),
                                     (MINUTE+40,'BTCUSD','source'),(MINUTE+40,ASSET,'')):
                self.assertIsNone(self.detector.detect(self.db,asset,now,source))
            self.assertEqual(statements,[])
        finally:self.db.set_trace_callback(None)

    def test_missing_source_schema_returns_no_observation(self):
        empty=sqlite3.connect(':memory:');self.addCleanup(empty.close)
        self.assertIsNone(self.detector.detect(empty,ASSET,MINUTE+40,'source'))


if __name__=='__main__':unittest.main()
