"""Shadow lifecycle tests: temporary state/source files and deterministic samples."""
from contextlib import closing, redirect_stderr
import io
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from signaldesk import learning_worker as worker, learning_data, learning_model
from signaldesk import model_validation
from signaldesk.instance import InstanceLock
from test_sensitivity import SCHEMA, BASE, RISING, add_signal


def examples(n=600, start=1000, first_id=1, force_loss=False):
    result = []
    for index in range(n):
        win = index % 2 if not force_loss else 0
        result.append(dict(id=first_id + index, source_key='fixture-source', asset='EURUSD',
                           created=start + index * 120, due=start + index * 120 + 60,
                           x=[2. if win else -2., 1. if win else -1., .5, .2, .5, 1.],
                           y=win, payout=92., evidence_hash='a' * 64))
    return result


def collection(rows):
    return dict(state='ready', source_key='fixture-source', processed=128, accepted=128,
                excluded={}, pending_id=None, cursor_id=max(r['id'] for r in rows) if rows else 0,
                bootstrap_start_id=0, full_archive_audit=False,
                total_processed=len(rows), total_valid=len(rows), total_excluded=0)


class LearningWorkerTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.folder = Path(temporary.name)
        self.source = self.folder / 'analysis.sqlite3'
        with closing(sqlite3.connect(self.source)) as db:
            db.execute('CREATE TABLE no_source_mutation(value TEXT)')
            db.execute("INSERT INTO no_source_mutation VALUES ('source stays unchanged')")
            db.commit()
        self.original_source = self.source.read_bytes()
        self.rows = examples()
        self.now = self.rows[-1]['due'] + 100

    def run_rows(self, rows=None, now=None, **options):
        rows = self.rows if rows is None else rows
        evaluated_at = self.now if now is None else now
        with patch.object(learning_data, 'collect', return_value=collection(rows)), \
             patch.object(learning_data, 'load_samples', return_value=rows), \
             patch.object(worker.time, 'time', return_value=evaluated_at):
            result = worker.run_cycle(self.folder, now=evaluated_at, **options)
        self.assertEqual(self.source.read_bytes(), self.original_source)
        return result

    def read_meta(self):
        with closing(sqlite3.connect(self.folder / 'learning/learning.sqlite3')) as db:
            return worker._meta(db)

    def artifact_path(self, status):
        return self.folder / 'learning/models' / (status['candidate_id'] + '.json')

    def test_initial_training_writes_immutable_candidate_and_keeps_source_unchanged(self):
        status = self.run_rows()
        self.assertEqual(status['state'], 'trained', status)
        self.assertTrue(status['enabled'])
        self.assertEqual(status['mode'], 'SHADOW_LEARNING')
        self.assertFalse(status['promotion_allowed'])
        self.assertFalse(status['model_live'])
        self.assertEqual(status['orders'], 0)
        artifact = json.loads(self.artifact_path(status).read_text(encoding='utf-8'))
        self.assertEqual(artifact['model']['candidate_id'], status['candidate_id'])
        self.assertEqual(status['successful_fits'], 1)
        self.assertIn('Хронологическая проверка истории', (self.folder / 'learning/report.md').read_text(encoding='utf-8'))
        self.assertEqual(self.read_meta()['candidate_id'], status['candidate_id'])

    def test_insufficient_data_waits_without_a_fake_model(self):
        status = self.run_rows(examples(100))
        self.assertEqual(status['state'], 'waiting')
        self.assertIsNone(status['candidate_id'])
        self.assertEqual(list((self.folder / 'learning').glob('models/*.json')), [])
        self.assertEqual(status['collection']['total_valid'], 100)

    def test_real_causal_source_collection_to_model_fit_and_restart(self):
        actual = self.folder / 'actual-pipeline'
        actual.mkdir()
        source = actual / 'analysis.sqlite3'
        with closing(sqlite3.connect(source)) as db:
            db.executescript(SCHEMA)
            model_validation.register_protocol(db, BASE - 1000)
            db.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)', ('EURUSD', BASE - 1000, 92, 1, 1))
            for index in range(512):
                add_signal(db, index, RISING, 'call', exit_price=1.05 if index % 2 else .95)
            db.commit()
        before = source.read_bytes()
        status = worker.run_cycle(actual, now=BASE + 511 * 1800 + 100, budget_seconds=30, batch_size=512)
        self.assertEqual(status['state'], 'trained', status)
        self.assertEqual(status['collection']['total_valid'], 512)
        self.assertGreater(status['holdout']['unfiltered']['wins'], 0)
        self.assertGreater(status['holdout']['unfiltered']['losses'], 0)
        self.assertLess(status['holdout']['unfiltered']['unit_ev'], 0)
        self.assertFalse(status['promotion_allowed'])
        self.assertEqual(source.read_bytes(), before)
        second = worker.run_cycle(actual, now=BASE + 511 * 1800 + 101, budget_seconds=30)
        self.assertEqual(second['candidate_id'], status['candidate_id'])
        self.assertEqual(second['new_verified_since_fit'], 0)

    def test_restart_preserves_last_good_model_without_retraining(self):
        first = self.run_rows()
        path = self.artifact_path(first)
        before, stamp = path.read_bytes(), path.stat().st_mtime_ns
        with patch.object(learning_model, 'train', side_effect=AssertionError('No new outcomes')):
            second = self.run_rows(now=self.now + 1000)
        self.assertEqual(second['candidate_id'], first['candidate_id'])
        self.assertEqual((path.read_bytes(), path.stat().st_mtime_ns), (before, stamp))
        self.assertEqual(second['state'], 'collecting')

    def test_retrain_requires_100_new_results_including_losses_and_fifteen_minutes(self):
        first = self.run_rows()
        extra = examples(100, start=self.now + 120, first_id=601, force_loss=True)
        ninety_nine = self.rows + extra[:99]
        later = extra[-1]['due'] + 100
        with patch.object(learning_model, 'train', side_effect=AssertionError('99 is insufficient')):
            self.assertEqual(self.run_rows(ninety_nine, now=later)['candidate_id'], first['candidate_id'])
        # A separate cycle with 100 results but a newly fitted clock still waits.
        with closing(sqlite3.connect(self.folder / 'learning/learning.sqlite3')) as db:
            worker._save_meta(db, dict(last_fit_at=later - 100))
        with patch.object(learning_model, 'train', side_effect=AssertionError('Cadence has not elapsed')):
            self.assertEqual(self.run_rows(self.rows + extra, now=later)['candidate_id'], first['candidate_id'])
        status = self.run_rows(self.rows + extra, now=later + 900)
        self.assertEqual(status['state'], 'trained')
        self.assertEqual(status['successful_fits'], 2)
        self.assertNotEqual(status['candidate_id'], first['candidate_id'])
        self.assertEqual(status['reference_model_id'], first['candidate_id'])
        self.assertTrue(self.artifact_path(first).exists())

    def test_source_error_and_budget_preserve_last_good_candidate(self):
        first = self.run_rows()
        path = self.artifact_path(first)
        original = path.read_bytes()
        with patch.object(learning_data, 'collect', side_effect=OSError('PRIVATE_SOURCE_OR_TOKEN')):
            bad = worker.run_cycle(self.folder, now=self.now + 100)
        self.assertEqual(bad['state'], 'unavailable')
        self.assertNotIn('PRIVATE', json.dumps(bad))
        self.assertEqual(self.read_meta()['candidate_id'], first['candidate_id'])
        clock = [0.]
        def delayed(*args, check, **kwargs):
            clock[0] = 2.
            check()
        with patch.object(worker.time, 'monotonic', side_effect=lambda: clock[0]), \
             patch.object(learning_data, 'collect', side_effect=delayed):
            limited = worker.run_cycle(self.folder, now=self.now + 200, budget_seconds=.1)
        self.assertEqual(limited['state'], 'unavailable')
        self.assertEqual(limited['reason_codes'], ['LEARNING_CYCLE_BUDGET_EXCEEDED'])
        self.assertEqual(path.read_bytes(), original)
        self.assertEqual(self.read_meta()['candidate_id'], first['candidate_id'])

    def test_stop_before_source_read_is_responsive_and_never_opens_source(self):
        state = self.folder / 'learning'
        state.mkdir()
        (state / worker.STOP).write_text('stop', encoding='ascii')
        with patch.object(learning_data, 'collect', side_effect=AssertionError('Source must not be read')):
            status = worker.run_cycle(self.folder, now=self.now)
        self.assertEqual(status['state'], 'stopped')
        self.assertFalse(status['running'])
        self.assertEqual(status['reason_codes'], ['LEARNING_STOP_REQUESTED'])

    def test_model_artifacts_cannot_be_overwritten_or_traversed(self):
        status = self.run_rows()
        path = self.artifact_path(status)
        before = path.read_bytes()
        artifact = json.loads(before)
        digest = worker._publish_artifact(self.folder / 'learning', artifact)
        self.assertEqual(digest, self.read_meta()['artifact_sha256'])
        artifact['holdout'] = {'different': 'report under same candidate identity'}
        with self.assertRaises(ValueError):
            worker._publish_artifact(self.folder / 'learning', artifact)
        self.assertEqual(path.read_bytes(), before)
        with self.assertRaises(ValueError):
            worker._model_path(self.folder / 'learning', '../outside')

    def test_modified_candidate_does_not_get_silently_trusted_or_replaced(self):
        first = self.run_rows()
        self.artifact_path(first).write_text('{}', encoding='utf-8')
        with patch.object(learning_data, 'collect', side_effect=AssertionError('Do not proceed after corrupt model')):
            status = worker.run_cycle(self.folder, now=self.now + 1000)
        self.assertEqual(status['state'], 'unavailable')
        self.assertEqual(self.read_meta()['candidate_id'], first['candidate_id'])

    def test_forward_replay_uses_only_later_samples_and_actual_variable_payouts(self):
        status = self.run_rows()
        artifact = json.loads(self.artifact_path(status).read_text(encoding='utf-8'))
        later = examples(2, start=self.now + 120, first_id=9990)
        later[0].update(y=1, payout=50.)
        later[1].update(y=0, payout=100.)
        equal = dict(later[0], id=9988, created=self.now, due=self.now + 60)
        other = dict(later[0], id=9989, source_key='other-source')
        with closing(sqlite3.connect(':memory:')) as db, patch.object(learning_model, 'predict', return_value=.8):
            worker._ensure_worker_schema(db)
            result = worker._replay_later_observations(db, artifact,
                self.rows + [equal, other] + later, later[-1]['due'] + 10, lambda: None)
            self.assertEqual((result['n'], result['selected_n']), (2, 2))
            self.assertAlmostEqual(result['selected_unit_ev'], -.25)
            self.assertFalse(result['timely_prediction_delivery'])
            self.assertFalse(result['eligible_for_live'])
            repeated = worker._replay_later_observations(db, artifact, later, later[-1]['due'] + 20, lambda: None)
            self.assertEqual(repeated['n'], 2)

    def test_training_asof_is_not_a_prospective_publication_time(self):
        status = self.run_rows()
        artifact = json.loads(self.artifact_path(status).read_text(encoding='utf-8'))
        barrier = artifact['prospective_not_before']
        self.assertGreater(barrier, artifact['model']['created_at'])
        before_publication_barrier = examples(1, start=self.now + 1, first_id=9000)[0]
        exactly_barrier = examples(1, start=barrier, first_id=9001)[0]
        later = examples(1, start=barrier + 1, first_id=9002)[0]
        with closing(sqlite3.connect(':memory:')) as db, patch.object(learning_model, 'predict', return_value=.8):
            worker._ensure_worker_schema(db)
            result = worker._replay_later_observations(db, artifact,
                [before_publication_barrier, exactly_barrier, later], later['due'] + 10, lambda: None)
        self.assertEqual(result['n'], 1)
        self.assertEqual(result['prospective_not_before'], barrier)

    def test_publication_that_outlasts_registration_barrier_cannot_activate_a_model(self):
        clock = [self.now]
        original_publish = worker._publish_artifact
        def delayed_publish(folder, artifact):
            digest = original_publish(folder, artifact)
            clock[0] = artifact['prospective_not_before'] + 1
            return digest
        with patch.object(learning_data, 'collect', return_value=collection(self.rows)), \
             patch.object(learning_data, 'load_samples', return_value=self.rows), \
             patch.object(worker.time, 'time', side_effect=lambda: clock[0]), \
             patch.object(worker, '_publish_artifact', side_effect=delayed_publish):
            status = worker.run_cycle(self.folder, now=self.now)
        self.assertEqual(status['state'], 'unavailable')
        self.assertNotIn('candidate_id', self.read_meta())

    def test_duplicate_cycle_does_not_overwrite_active_status(self):
        state = self.folder / 'learning'
        lock = InstanceLock(state / 'cycle.lock')
        self.assertTrue(lock.acquire())
        try:
            with patch.object(learning_data, 'collect', side_effect=AssertionError('Duplicate cycle')):
                status = worker.run_cycle(self.folder, now=self.now)
        finally:
            lock.close()
        self.assertEqual(status['state'], 'busy')
        self.assertFalse((state / worker.STATUS).exists())

    def test_main_once_and_worker_instance_lock(self):
        with patch.object(worker, 'run_cycle', return_value={'state': 'waiting'}) as cycle:
            self.assertEqual(worker.main(['--folder', str(self.folder), '--once']), 0)
            cycle.assert_called_once()
        lock = InstanceLock(self.folder / 'learning/worker.lock')
        self.assertTrue(lock.acquire())
        try:
            with patch.object(worker, 'run_cycle', side_effect=AssertionError('Duplicate worker')):
                self.assertEqual(worker.main(['--folder', str(self.folder), '--once']), 3)
        finally:
            lock.close()

    def test_invalid_budget_batch_and_deadline_are_rejected(self):
        for values in (dict(budget_seconds=0), dict(budget_seconds=float('nan')),
                       dict(batch_size=0), dict(batch_size=True), dict(batch_size=513), dict(now=-1)):
            with self.subTest(values=values), self.assertRaises(ValueError):
                worker.run_cycle(self.folder, **values)
        for values in (['--deadline', '0'], ['--deadline', 'inf'], ['--batch-size', '513']):
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as raised:
                worker.main(['--folder', str(self.folder), *values])
            self.assertEqual(raised.exception.code, 2)


if __name__ == '__main__':
    unittest.main()
