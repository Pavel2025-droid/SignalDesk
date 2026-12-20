"""Durable, independently budgeted candle attempts on isolated local sources."""
import copy
from contextlib import closing
import importlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from signaldesk import candle_learning as cl
from signaldesk.shadow_frames import PAIRS
from signaldesk.shadow_live import source_key


class Clock:
    def __init__(self):
        self.timestamp = 1_800_000_000.0
        self.elapsed = 100.0

    def wall(self):
        return self.timestamp

    def monotonic(self):
        return self.elapsed

    def advance(self, seconds):
        self.timestamp += seconds
        self.elapsed += seconds


class CandleScheduleTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.folder = Path(temporary.name).resolve()
        (self.folder / 'shadow').mkdir()
        (self.folder / 'learning').mkdir()
        self.analysis = self.folder / 'analysis.sqlite3'
        self.evaluation = self.folder / 'shadow' / 'evaluation.sqlite3'
        for path, table in ((self.analysis, 'source_marker'),
                            (self.evaluation, 'frame_results')):
            with closing(sqlite3.connect(path)) as database, database:
                database.execute(f'CREATE TABLE {table} (marker TEXT)')
                database.execute(f'INSERT INTO {table} VALUES (?)', ('source fixture',))
        self.sources_before = {path: path.read_bytes() for path in (self.analysis, self.evaluation)}
        self.clock = Clock()
        self.calls = []

    def report(self):
        return json.loads((self.folder / 'learning' / 'candles.json').read_text(encoding='utf-8'))

    def test_loaded_report_codes_are_not_free_text(self):
        self.refresh()
        report=self.report()
        report['runs']['120_60']['reason_codes']=['PRIVATE_UNVALIDATED_REASON']
        report['attempts']['300_300']['state']='error'
        report['attempts']['300_300']['error_code']='PRIVATE_UNVALIDATED_ERROR'
        path=self.folder/'learning/candles.json'
        path.write_text(json.dumps(report),encoding='utf-8')
        self.refresh()
        for name in ('candles.json','candles.md'):
            content=(self.folder/'learning'/name).read_text(encoding='utf-8')
            self.assertNotIn('PRIVATE_UNVALIDATED',content)

    @staticmethod
    def key(pair):
        return f'{pair[0]}_{pair[1]}'

    @staticmethod
    def result(pair, generation='original', state='trained'):
        result = dict(state=state, period=pair[0], horizon=pair[1], n=800, times=50,
                      minimum_rows=500, minimum_times=30, eligible_for_live=False)
        if state == 'trained':
            result.update(run_id=f'{pair[0]}_{pair[1]}_{generation}',
                          fit=dict(means=[.1], scales=[1.], weights=[.2],
                                   intercept=.3, prior=.5),
                          training=540, control=240, purged=20,
                          last_train_due=1_799_990_000., first_test=1_799_991_000.,
                          brier=.24, constant_brier=.25, at65=0)
        return result

    def refresh(self, *, duration=4.3, durations=None, errors=None, waiting=(), generation='original'):
        # A fresh module on every call rules out a process-local queue or cache.
        importlib.reload(cl)
        durations = durations or {}
        errors = errors or {}

        def examples(database, period, horizon, now, key, check):
            self.assertIsInstance(database, sqlite3.Connection)
            self.assertEqual(key, source_key(self.analysis))
            self.assertEqual(now, self.clock.wall())
            check()
            return [dict(protocol=(period, horizon))]

        def train(rows, period, horizon, check):
            pair = (period, horizon)
            self.calls.append(pair)
            self.assertEqual(rows, [dict(protocol=pair)])
            check()
            self.clock.advance(durations.get(pair, duration))
            check()
            if pair in errors:
                raise errors[pair]
            return self.result(pair, generation, 'waiting' if pair in waiting else 'trained')

        with patch.object(cl, 'examples', side_effect=examples), \
                patch.object(cl, 'train', side_effect=train):
            result = cl.refresh(self.folder, now=self.clock.wall(),
                                monotonic=self.clock.monotonic, wall_clock=self.clock.wall,
                                budget_seconds=6)
        return result

    def assert_envelope(self, report):
        self.assertEqual(report['format_version'], 2)
        self.assertEqual(report['version'], 'paper_candle_training_v1')
        self.assertEqual(report['mode'], 'SHADOW_ONLY')
        self.assertIs(report['eligible_for_live'], False)
        self.assertIs(report['trading_enabled'], False)
        self.assertEqual(set(report['attempts']), {self.key(pair) for pair in PAIRS})
        for attempt in report['attempts'].values():
            self.assertTrue({'state', 'attempted_at', 'completed_at', 'elapsed_seconds',
                             'next_due', 'error_code'} <= set(attempt))
        for name, path in (('analysis', self.analysis), ('evaluation', self.evaluation)):
            self.assertEqual(report['source_identity'][name],
                             dict(device=path.stat().st_dev, inode=path.stat().st_ino))
        self.assertTrue((self.folder / 'learning' / 'candles.md').is_file())
        self.assertFalse(list((self.folder / 'learning').glob('*.tmp')))
        for path, original in self.sources_before.items():
            self.assertEqual(path.read_bytes(), original, f'learner wrote to source {path.name}')

    def assert_completed(self, report, pair, state='trained', elapsed=4.3, retry=900):
        key = self.key(pair)
        attempt = report['attempts'][key]
        self.assertEqual(attempt['state'], state)
        self.assertAlmostEqual(attempt['elapsed_seconds'], elapsed)
        self.assertAlmostEqual(attempt['completed_at'] - attempt['attempted_at'], elapsed, places=5)
        self.assertAlmostEqual(attempt['next_due'] - attempt['completed_at'], retry)
        if state in ('trained', 'waiting'):
            self.assertIn(key, report['runs'])
            self.assertLessEqual(attempt['attempted_at'], report['runs'][key]['as_of'])
            self.assertLessEqual(report['runs'][key]['as_of'], attempt['completed_at'])
        else:
            self.assertIsInstance(attempt['error_code'], str)
            self.assertRegex(attempt['error_code'], r'^[A-Z][A-Z0-9_]*$')

    def test_four_4_point_3_second_attempts_each_have_their_own_budget(self):
        for count, pair in enumerate(PAIRS, start=1):
            self.refresh()
            report = self.report()
            self.assert_envelope(report)
            self.assertEqual(self.calls, list(PAIRS[:count]))
            self.assertEqual(set(report['runs']), {self.key(p) for p in PAIRS[:count]})
            self.assert_completed(report, pair)
            for pending in PAIRS[count:]:
                attempt = report['attempts'][self.key(pending)]
                self.assertEqual(attempt['state'], 'not_attempted')
                self.assertIsNone(attempt['attempted_at'])
                self.assertIsNone(attempt['completed_at'])
                self.assertIsNone(attempt['elapsed_seconds'])

    def test_default_clock_call_publishes_first_slow_result_before_other_pairs(self):
        def train(rows, period, horizon, check):
            pair = (period, horizon)
            self.calls.append(pair)
            self.clock.advance(4.3)
            check()
            return self.result(pair)

        with patch.object(cl.time, 'time', side_effect=self.clock.wall), \
                patch.object(cl.time, 'monotonic', side_effect=self.clock.monotonic), \
                patch.object(cl, 'examples', return_value=[]), \
                patch.object(cl, 'train', side_effect=train):
            cl.refresh(self.folder)
        self.assertEqual(self.calls, [PAIRS[0]])
        self.assertEqual(set(self.report()['runs']), {self.key(PAIRS[0])})
        self.assert_completed(self.report(), PAIRS[0])

    def test_second_timeout_preserves_first_and_rotates_to_third_and_fourth(self):
        self.refresh()
        first = copy.deepcopy(self.report()['runs'][self.key(PAIRS[0])])
        self.refresh(durations={PAIRS[1]: 6.1})
        report = self.report()
        self.assert_envelope(report)
        self.assertEqual(report['runs'], {self.key(PAIRS[0]): first})
        self.assert_completed(report, PAIRS[1], 'timeout', elapsed=6.1, retry=180)
        self.refresh()
        self.refresh()
        self.assertEqual(self.calls, list(PAIRS))
        report = self.report()
        self.assertEqual(report['runs'][self.key(PAIRS[0])], first)
        self.assertEqual(set(report['runs']), {self.key(p) for p in (PAIRS[0], PAIRS[2], PAIRS[3])})
        self.clock.advance(180)
        self.refresh()
        self.assertEqual(self.calls, [*PAIRS, PAIRS[1]])
        self.assert_completed(self.report(), PAIRS[1])

    def test_waiting_is_a_completed_result_and_does_not_inherit_error_retry(self):
        self.refresh(waiting=(PAIRS[0],))
        report = self.report()
        self.assert_envelope(report)
        self.assert_completed(report, PAIRS[0], 'waiting')
        self.assertEqual(report['runs'][self.key(PAIRS[0])]['n'], 800)
        self.assertNotIn('fit', report['runs'][self.key(PAIRS[0])])
        self.refresh()
        self.assertEqual(self.calls, list(PAIRS[:2]))

    def test_restarts_do_not_duplicate_fresh_completed_attempts(self):
        for _ in PAIRS:
            self.refresh()
        before = self.report()
        for _ in range(3):
            self.refresh()
        self.assertEqual(self.calls, list(PAIRS))
        self.assertEqual(self.report()['runs'], before['runs'])
        self.assertEqual(self.report()['attempts'], before['attempts'])
        self.clock.advance(900)
        self.refresh(generation='new')
        self.assertEqual(self.calls, [*PAIRS, PAIRS[0]])
        self.assertEqual(self.report()['runs'][self.key(PAIRS[0])]['run_id'], '120_60_new')

    def test_v1_migration_keeps_fit_run_id_and_original_result_time(self):
        old_as_of = self.clock.wall() - 3_600
        old_runs = {self.key(pair): self.result(pair, 'legacy') for pair in PAIRS}
        legacy = dict(version='paper_candle_training_v1', source_key=source_key(self.analysis),
                      at_utc='2027-01-15T07:00:00+00:00', as_of=old_as_of,
                      mode='SHADOW_ONLY', eligible_for_live=False, trading_enabled=False,
                      runs=old_runs)
        (self.folder / 'learning' / 'candles.json').write_text(json.dumps(legacy), encoding='utf-8')
        self.refresh(duration=.75, errors={PAIRS[0]: ValueError('private migration failure')})
        report = self.report()
        self.assert_envelope(report)
        self.assertEqual(self.calls, [PAIRS[0]])
        for key, old in old_runs.items():
            self.assertEqual(report['runs'][key]['fit'], old['fit'])
            self.assertEqual(report['runs'][key]['run_id'], old['run_id'])
            self.assertEqual(report['runs'][key]['as_of'], old_as_of)
        self.assert_completed(report, PAIRS[0], 'error', elapsed=.75, retry=180)

    def test_error_heartbeat_never_freshens_last_good_fit_or_leaks_exception(self):
        for _ in PAIRS:
            self.refresh()
        last_good = copy.deepcopy(self.report()['runs'][self.key(PAIRS[0])])
        self.clock.advance(900)
        secret = 'token=SECRET_TOKEN_42 C:\\private\\account.sqlite3 user@example.invalid'
        self.refresh(duration=.75, errors={PAIRS[0]: ValueError(secret)})
        report = self.report()
        self.assert_envelope(report)
        self.assertEqual(report['runs'][self.key(PAIRS[0])], last_good)
        self.assertGreater(report['as_of'], last_good['as_of'])
        self.assert_completed(report, PAIRS[0], 'error', elapsed=.75, retry=180)
        for path in (self.folder / 'learning').iterdir():
            if path.is_file():
                text = path.read_text(encoding='utf-8')
                self.assertNotIn('SECRET_TOKEN_42', text)
                self.assertNotIn('user@example.invalid', text)
                self.assertNotIn('account.sqlite3', text)
        self.refresh()
        self.assertEqual(self.calls[-1], PAIRS[1])

    def test_stop_request_prevents_all_sqlite_access_and_does_not_fabricate_results(self):
        self.refresh()
        before = self.report()
        (self.folder / 'learning' / 'stop.request').write_text('stop', encoding='utf-8')
        importlib.reload(cl)
        with patch.object(cl.sqlite3, 'connect', side_effect=AssertionError('SQLite opened after stop')), \
                patch.object(cl, 'examples', side_effect=AssertionError('examples after stop')), \
                patch.object(cl, 'train', side_effect=AssertionError('fit after stop')):
            result = cl.refresh(self.folder, now=self.clock.wall(), monotonic=self.clock.monotonic,
                                wall_clock=self.clock.wall, budget_seconds=6)
        self.assertEqual(result['state'], 'stopped')
        report = self.report()
        self.assert_envelope(report)
        self.assertEqual(report['runs'], before['runs'])
        self.assertEqual(report['attempts'], before['attempts'])
        (self.folder / 'learning' / 'stop.request').unlink()
        self.refresh()
        self.assertEqual(self.calls, list(PAIRS[:2]))

    def test_replaced_source_never_reuses_previous_source_fit(self):
        for source in ('analysis', 'evaluation'):
            with self.subTest(source=source):
                for _ in PAIRS:
                    self.refresh()
                old_report = self.report()
                old_ids = {run['run_id'] for run in old_report['runs'].values()}
                path = getattr(self, source)
                replacement = path.with_suffix('.replacement.sqlite3')
                with closing(sqlite3.connect(replacement)) as database, database:
                    database.execute('CREATE TABLE frame_results (marker TEXT)')
                    database.execute('INSERT INTO frame_results VALUES (?)', ('new source',))
                replacement.replace(path)
                self.sources_before[path] = path.read_bytes()
                self.refresh(generation=f'new_{source}')
                report = self.report()
                self.assert_envelope(report)
                self.assertNotEqual(report['source_identity'][source], old_report['source_identity'][source])
                self.assertEqual(len(report['runs']), 1)
                self.assertFalse(old_ids & {run['run_id'] for run in report['runs'].values()})
                self.assertEqual(sum(a['state'] == 'not_attempted' for a in report['attempts'].values()), 3)


if __name__ == '__main__':
    unittest.main()
