"""Candle training is visible per protocol without freshening an older fit."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

from signaldesk import signal_dashboard as dashboard, shadow_live


PAIRS = ((120, 60), (120, 120), (300, 60), (300, 300))


class CandleTrainingPanelTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.folder = Path(temporary.name).resolve()
        (self.folder / 'learning').mkdir()
        (self.folder / 'shadow').mkdir()
        (self.folder / 'analysis.sqlite3').write_bytes(b'analysis identity fixture')
        (self.folder / 'shadow/evaluation.sqlite3').write_bytes(b'evaluation identity fixture')
        self.path = self.folder / 'learning/candles.json'
        self.stamp = 5010.
        identity = {}
        for name, path in (('analysis', self.folder / 'analysis.sqlite3'),
                           ('evaluation', self.folder / 'shadow/evaluation.sqlite3')):
            stat = path.stat()
            identity[name] = dict(device=stat.st_dev, inode=stat.st_ino)
        self.data = dict(version='paper_candle_training_v1', format_version=2,
                         mode='SHADOW_ONLY', as_of=5000.,
                         source_key=shadow_live.source_key(self.folder / 'analysis.sqlite3'),
                         source_identity=identity, trading_enabled=False,
                         eligible_for_live=False, runs={}, attempts={})
        for period, horizon in PAIRS:
            self.data['attempts'][f'{period}_{horizon}'] = dict(
                state='not_attempted', attempted_at=None, completed_at=None,
                elapsed_seconds=0., next_due=0., error_code=None)

    def run_result(self, key='120_60', *, trained=False, as_of=5000.):
        period, horizon = map(int, key.split('_'))
        result = dict(state='waiting', period=period, horizon=horizon, n=20, times=2,
                      minimum_rows=500, minimum_times=30, sample_limit=6000,
                      reason_codes=['MIN_ROWS'], as_of=as_of)
        if trained:
            result.update(state='trained', n=800, times=50, training=634, purged=16,
                          control=150, brier=.2, constant_brier=.25, reason_codes=[])
        self.data['runs'][key] = result
        self.data['attempts'][key].update(state=result['state'], attempted_at=as_of,
                                          completed_at=as_of, next_due=as_of + 900)
        return result

    def read(self):
        self.path.write_text(json.dumps(self.data), encoding='utf-8')
        return dashboard._training(self.folder, self.stamp)

    def test_partial_report_keeps_completed_pair_and_unknown_is_not_zero(self):
        self.run_result()
        result = self.read()
        self.assertIsNotNone(result)
        self.assertEqual(len(result), 4)
        self.assertIn('20 примеров', result['120_60'])
        self.assertIn('6000', result['120_60'])
        self.assertIn('не запускалась', result['300_300'])
        self.assertNotIn('0 примеров', result['300_300'])

    def test_heartbeat_does_not_freshen_old_fit_and_timeout_is_visible(self):
        self.run_result(trained=True, as_of=3800.)
        self.data['attempts']['120_60'].update(
            state='timeout', attempted_at=4994., completed_at=5000.,
            elapsed_seconds=6., error_code='CANDLE_BUDGET_EXCEEDED')
        result = self.read()
        self.assertIn('Устаревший результат', result['120_60'])
        self.assertIn('0.20000', result['120_60'])
        self.assertIn('лимит времени', result['120_60'])
        self.assertIn('01.01 01:03 UTC', result['120_60'])

    def test_fresh_fit_is_retained_and_latest_error_has_no_exception_text(self):
        self.run_result(trained=True)
        self.data['attempts']['120_60'].update(
            state='error', attempted_at=5001., completed_at=5002.,
            error_code='<script>PRIVATE_EXCEPTION</script>', exception='PRIVATE_TOKEN')
        result = self.read()
        self.assertIn('Сохранён предыдущий результат', result['120_60'])
        self.assertIn('ошибка', result['120_60'])
        self.assertNotIn('PRIVATE', str(result))
        self.assertNotIn('<script>', str(result))

    def test_bad_pair_or_attempt_does_not_hide_other_pairs(self):
        self.run_result()
        self.run_result('300_60', trained=True)
        self.run_result('120_120')['n'] = 'PRIVATE_INVALID_NUMBER'
        self.data['attempts']['300_300'] = {'state': ['PRIVATE_INVALID_STATE']}
        result = self.read()
        self.assertIn('20 примеров', result['120_60'])
        self.assertIn('0.20000', result['300_60'])
        self.assertNotIn('PRIVATE', str(result))
        self.assertNotIn('0 примеров', result['120_120'])

    def test_waiting_reasons_and_stopped_attempt_are_allowlisted(self):
        self.run_result()['reason_codes'] = ['MIN_ROWS', 'PRIVATE_REASON']
        self.data['attempts']['300_60'].update(
            state='stopped', attempted_at=5000., completed_at=5000.,
            error_code='PRIVATE_STOP_REASON')
        result = self.read()
        self.assertIn('меньше 500 примеров', result['120_60'])
        self.assertIn('остановлена', result['300_60'])
        self.assertNotIn('PRIVATE', str(result))

    def test_missing_source_shows_unavailable_without_reusing_old_fit(self):
        self.run_result(trained=True)
        self.data['source_available'] = False
        self.data['attempts']['120_60'].update(
            state='error', error_code='CANDLE_SOURCE_UNAVAILABLE')
        (self.folder / 'shadow/evaluation.sqlite3').unlink()
        result = self.read()
        self.assertEqual(len(result), 4)
        self.assertIn('Источник данных недоступен', result['120_60'])
        self.assertNotIn('0.20000', str(result))

    def test_future_result_is_unknown_while_other_pair_remains_visible(self):
        self.run_result(as_of=self.stamp + 1)
        self.run_result('300_60')
        result = self.read()
        self.assertNotIn('20 примеров', result['120_60'])
        self.assertIn('20 примеров', result['300_60'])

    def test_replaced_source_and_unsafe_envelope_are_rejected(self):
        self.run_result()
        original = copy.deepcopy(self.data)
        for field in ('analysis', 'evaluation'):
            self.data = copy.deepcopy(original)
            self.data['source_identity'][field]['inode'] += 1
            self.assertIsNone(self.read())
        for field, value in (('source_key', 'other'), ('trading_enabled', True),
                             ('eligible_for_live', True), ('format_version', 3)):
            self.data = copy.deepcopy(original)
            self.data[field] = value
            self.assertIsNone(self.read())

    def test_legacy_report_uses_original_top_level_result_time(self):
        self.data.pop('format_version')
        self.data.pop('source_identity')
        self.data.pop('attempts')
        for period, horizon in PAIRS:
            self.data['runs'][f'{period}_{horizon}'] = dict(
                state='waiting', period=period, horizon=horizon, n=20, times=2,
                minimum_rows=500, minimum_times=30)
        self.assertEqual(len(self.read()), 4)
        self.stamp = 6201.
        self.assertIsNone(self.read())

    def test_partial_training_can_render_with_and_without_forward_metrics(self):
        training = {'120_60': '20 примеров <script>escaped</script>'}
        forward = dict(n=0, candles={})
        for period, horizon in PAIRS:
            forward['candles'][f'{period}_{horizon}'] = dict(
                n=0, wins=0, baseline_wins=0, minutes=0, pending=0, ties=0,
                unavailable=0, abstain=0, rejected=0)
        for data in ({'frame_training': training},
                     {'forward': forward, 'frame_training': training}):
            with self.subTest(forward='forward' in data):
                text = dashboard.frame_panel(data)
                self.assertIn('20 примеров', text)
                self.assertIn('&lt;script&gt;', text)
                self.assertNotIn('<script>', text)


if __name__ == '__main__':
    unittest.main()
