"""Bounded candle cohorts retain their proofs, chronology and admission rules."""
from contextlib import closing
import json
import sqlite3
import unittest
from unittest.mock import patch

from signaldesk import candle_learning as cl, shadow_frames as frames


BASE = 1800000000.
KEY = 'isolated-candle-source'
LEGACY_QUERY = """SELECT t.created,t.asset,t.direction,t.receipt_hash,r.result,r.exit_ts,r.exit_price,r.received,
                      e.receipt_hash,e.payload_json,t.entry
                FROM frame_trials t JOIN frame_results r USING(receipt_id,period,horizon)
                JOIN evaluation_records e ON e.receipt_id=t.receipt_id
               WHERE t.period=? AND t.horizon=? AND t.state='READY' AND r.result IN ('WIN','LOSS')
                 AND t.created BETWEEN ? AND ? ORDER BY t.created DESC,t.receipt_id DESC LIMIT ?"""


class QueryRecorder:
    def __init__(self, db, *, legacy=False):
        self.db = db
        self.legacy = legacy
        self.sql = None
        self.args = None

    def execute(self, sql, args):
        self.sql, self.args = sql, args
        return self.db.execute(LEGACY_QUERY if self.legacy else sql, args)


class CandleExampleTests(unittest.TestCase):
    def setUp(self):
        self.next_receipt = 0
        self.db = self.connection()
        self.addCleanup(self.db.close)

    def connection(self):
        db = sqlite3.connect(':memory:')
        frames.schema(db)
        db.execute('CREATE TABLE evaluation_records(receipt_id INTEGER PRIMARY KEY,'
                   'receipt_hash TEXT NOT NULL,payload_json TEXT NOT NULL)')
        return db

    def receipt(self, db, created, *, state='READY', label=None, payload_changes=None,
                frame_changes=None, record_hash=None, tick_offsets=(.5, None, 1.)):
        self.next_receipt += 1
        rid = self.next_receipt
        asset = 'ASSET_' + str(rid)
        candles = {str(period):dict(version=frames.VERSION, direction='call',
                                   closes=[1.01-i*.001 for i in range(10)],
                                   last_received=created-1,
                                   last_ts=int(created//period)*period-1)
                   for period in frames.PERIODS}
        for value in candles.values():
            value.update(frame_changes or {})
        payload = dict(prediction_id=rid, source_key=KEY, asset=asset, created=created,
                       recorded_at=created+1, prospective_not_before=created-10,
                       entry=1., candles=candles)
        payload.update(payload_changes or {})
        digest = frames._digest(payload)
        db.execute('INSERT INTO evaluation_records VALUES (?,?,?)',
                   (rid, record_hash or digest, json.dumps(payload)))
        for period, horizon in frames.PAIRS:
            due = created+horizon
            db.execute('INSERT INTO frame_trials VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                       (rid, period, horizon, created, due, asset, 1., 'call', 'call', state, digest))
            outcome = label or ('WIN' if (rid+period//60+horizon//60)%2 else 'LOSS')
            if outcome == 'PENDING':
                continue
            offset, price, received = tick_offsets
            price = price if price is not None else (1.1 if outcome == 'WIN' else .9)
            db.execute('INSERT INTO frame_results VALUES (?,?,?,?,?,?,?)',
                       (rid, period, horizon, outcome, due+offset, price, due+received))
        return asset

    def test_existing_time_index_bounds_the_chronological_query(self):
        self.receipt(self.db, BASE+.25)
        recorded = QueryRecorder(self.db)
        cl.examples(recorded, 120, 60, BASE+1000, KEY, lambda:None)
        self.assertIn('INDEXED BY frame_time', recorded.sql)
        plan = self.db.execute('EXPLAIN QUERY PLAN '+recorded.sql, recorded.args).fetchall()
        details = [row[-1] for row in plan]
        self.assertTrue(any('USING INDEX frame_time' in detail for detail in details), details)
        self.assertNotIn('USE TEMP B-TREE FOR ORDER BY', details)

    def test_expanded_query_equals_legacy_for_all_pairs_and_trims_whole_minute(self):
        # 101 simultaneous assets make the 6001st result fall within an older minute.
        for moment in range(62):
            for _ in range(101):
                self.receipt(self.db, BASE+moment*600+.25)
        now = BASE+62*600+1000
        self.assertEqual(cl.LIMIT, 6000)
        for pair in frames.PAIRS:
            with self.subTest(pair=pair):
                selected = cl.examples(self.db, *pair, now, KEY, lambda:None)
                legacy = cl.examples(QueryRecorder(self.db, legacy=True), *pair, now, KEY, lambda:None)
                self.assertEqual(selected, legacy)
                self.assertEqual(len(selected), 59*101)
                self.assertEqual(selected[0]['created'], BASE+3*600+.25)
                self.assertEqual(len({int(row['created']//60) for row in selected}), 59)
                self.assertEqual([row['asset'] for row in selected[:101]],
                                 ['ASSET_'+str(i) for i in range(304,405)])
                with patch.object(cl, 'LIMIT', 2400):
                    smaller = cl.examples(self.db, *pair, now, KEY, lambda:None)
                self.assertEqual(smaller, selected[-len(smaller):])
                self.assertEqual(cl.train(smaller, *pair, lambda:None)['reason_codes'], ['MIN_TIMES'])
                self.assertEqual(cl.train(selected, *pair, lambda:None)['state'], 'trained')

    def test_only_ready_binary_settled_outcomes_are_selected(self):
        valid = self.receipt(self.db, BASE+.25)
        for state in ('UNAVAILABLE', 'ABSTAIN', 'REJECTED'):
            self.receipt(self.db, BASE+.25, state=state)
        for label in ('TIE', 'REJECTED', 'PENDING'):
            self.receipt(self.db, BASE+.25, label=label)
        for pair in frames.PAIRS:
            selected = cl.examples(self.db, *pair, BASE+1000, KEY, lambda:None)
            self.assertEqual([row['asset'] for row in selected], [valid])
            self.assertEqual(selected, cl.examples(QueryRecorder(self.db, legacy=True),
                                                  *pair, BASE+1000, KEY, lambda:None))

    def test_seven_day_window_includes_exact_oldest_time(self):
        oldest = BASE+.25
        valid = self.receipt(self.db, oldest)
        self.receipt(self.db, oldest-.001)
        for pair in frames.PAIRS:
            selected = cl.examples(self.db, *pair, oldest+604800, KEY, lambda:None)
            self.assertEqual([row['asset'] for row in selected], [valid])

    def test_seven_second_grace_and_exit_window_are_inclusive(self):
        created = BASE+.25
        valid = self.receipt(self.db, created, label='WIN', tick_offsets=(0., 1.1, 5.))
        self.receipt(self.db, created+.001)
        selected = cl.examples(self.db, 120, 60, created+67, KEY, lambda:None)
        self.assertEqual([row['asset'] for row in selected], [valid])
        self.assertEqual(cl.examples(self.db, 120, 60, created+66.999, KEY, lambda:None), [])
        self.assertEqual(cl.examples(self.db, 120, 120, created+67, KEY, lambda:None), [])

    def test_source_and_causal_proof_errors_are_not_silently_excluded(self):
        created = BASE+.25
        cases = [
            dict(payload_changes={'source_key':'another-source'}),
            dict(record_hash='unmatched-receipt'),
            dict(payload_changes={'recorded_at':created+5.001}),
            dict(payload_changes={'prospective_not_before':created+.001}),
            dict(payload_changes={'entry':2.}),
            dict(payload_changes={'created':created+.001}),
            dict(frame_changes={'last_received':created+.001}),
            dict(frame_changes={'last_ts':BASE}),
            dict(frame_changes={'direction':'put'}),
            dict(frame_changes={'closes':[1.]*9}),
            dict(tick_offsets=(-.001, 1.1, 1.)),
            dict(tick_offsets=(0., 1.1, 5.001)),
            dict(tick_offsets=(0., 1., 1.)),
        ]
        for changes in cases:
            with self.subTest(changes=changes), closing(self.connection()) as db:
                self.receipt(db, created, **changes)
                with self.assertRaises(ValueError):
                    cl.examples(db, 120, 60, created+1000, KEY, lambda:None)
        self.receipt(self.db, created)
        with self.assertRaises(ValueError):
            cl.examples(self.db, 120, 60, created+1000, 'wrong-source', lambda:None)


class CandleAdmissionTests(unittest.TestCase):
    @staticmethod
    def cohort(rows=500, times=30, step=300):
        return [dict(created=BASE+(i*times//rows)*step+1, y=i%2,
                     x=[.1, (-1)**i, 0., .2, .3, 1.], asset='A'+str(i), digest=str(i))
                for i in range(rows)]

    def test_499_500_rows_and_29_30_minutes_keep_their_thresholds(self):
        result = cl.train(self.cohort(rows=499), 300, 60, lambda:None)
        self.assertEqual(result['reason_codes'], ['MIN_ROWS'])
        self.assertEqual(result['minimum_rows'], 500)
        self.assertEqual(result['sample_limit'], 6000)
        self.assertEqual(sum(result['class_counts'].values()), 499)
        self.assertNotIn('training', result)
        result = cl.train(self.cohort(rows=600, times=29), 300, 60, lambda:None)
        self.assertEqual(result['reason_codes'], ['MIN_TIMES'])
        self.assertEqual(result['minimum_times'], 30)
        for rows, times in ((500,30), (600,30)):
            with self.subTest(rows=rows, times=times):
                result = cl.train(self.cohort(rows=rows, times=times), 300, 60, lambda:None)
                self.assertEqual(result['state'], 'trained')
                self.assertEqual(result['reason_codes'], [])

    def test_training_classes_require_twenty_each_and_control_both_classes(self):
        original = self.cohort(rows=800, times=50)
        boundary = BASE+35*300
        for minority in (19,20):
            samples = [dict(row) for row in original]
            before = [row for row in samples if row['created']+60+7<boundary]
            for index, row in enumerate(before):
                row['y'] = int(index<minority)
            result = cl.train(samples, 300, 60, lambda:None)
            self.assertEqual(result['training_class_counts']['1'], minority)
            self.assertEqual(result['state'], 'waiting' if minority==19 else 'trained')
            self.assertEqual(result['reason_codes'], ['MIN_TRAINING_CLASS'] if minority==19 else [])
        samples = [dict(row, y=0) if row['created']>=boundary else dict(row) for row in original]
        result = cl.train(samples, 300, 60, lambda:None)
        self.assertEqual(result['reason_codes'], ['CONTROL_CLASSES'])
        self.assertEqual(result['control_class_counts']['1'], 0)

    def test_chronological_part_sizes_have_explicit_reasons_and_counts(self):
        for counts, reason in (([3]*35+[30]*15, 'MIN_TRAINING_ROWS'),
                               ([15]*35+[3]*15, 'MIN_CONTROL_ROWS')):
            samples = []
            for minute, count in enumerate(counts):
                for _ in range(count):
                    index = len(samples)
                    samples.append(dict(created=BASE+minute*300+1, y=index%2,
                                        x=[.1, (-1)**index, 0., .2, .3, 1.],
                                        asset='A'+str(index), digest=str(index)))
            result = cl.train(samples, 300, 60, lambda:None)
            self.assertEqual(result['reason_codes'], [reason])
            self.assertEqual(result['training'], sum(counts[:35]))
            self.assertEqual(result['control'], sum(counts[35:]))
            self.assertEqual(result['training_times'], 35)
            self.assertEqual(result['training']+result['control']+result['purged'], len(samples))

    def test_exact_purge_boundary_stays_out_of_fit(self):
        samples = self.cohort(rows=800, times=50, step=60)
        baseline = cl.train(samples, 300, 300, lambda:None)
        boundary = BASE+35*60
        exact = dict(samples[0], created=boundary-300-7, digest='purge-equality')
        result = cl.train(samples+[exact], 300, 300, lambda:None)
        self.assertEqual(result['fit'], baseline['fit'])
        self.assertEqual(result['run_id'], baseline['run_id'])
        self.assertEqual(result['purged'], baseline['purged']+1)
        self.assertLess(result['last_train_due']+7, result['first_test'])
