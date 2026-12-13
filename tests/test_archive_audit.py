"""Complete resumable source accounting; synthetic SQLite, no broker/network."""
import json
from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from signaldesk import archive_audit as audit
from test_sensitivity import SCHEMA, BASE, RISING, add_signal


class ArchiveAuditTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.path = self.folder / 'analysis.sqlite3'
        self.source = sqlite3.connect(self.path)
        self.addCleanup(self.source.close)
        self.source.executescript(SCHEMA)
        self.source.commit()

    def signal(self, index=0, **options):
        add_signal(self.source, index, RISING, 'call', **options)
        self.source.commit()

    def cycle(self, now=BASE + 100, **options):
        return audit.run_cycle(self.folder, now=now, **options)

    def state(self):
        return closing(sqlite3.connect(self.folder / 'archive_audit/audit.sqlite3'))

    def test_from_first_id_resume_exact_and_source_unchanged(self):
        for i in range(3):
            self.signal(i)
        before = self.path.read_bytes()
        a = self.cycle(BASE + 5000, batch_size=1)
        self.assertEqual((a['frozen_total'], a['processed'], a['cursor_id']), (3, 1, 1))
        self.assertFalse(a['initial_complete'])
        b = self.cycle(BASE + 5001, batch_size=1)
        c = self.cycle(BASE + 5002, batch_size=1)
        self.assertEqual(b['frozen_asof'], a['frozen_asof'])
        self.assertEqual((c['processed'], c['strict_verified_unique']), (3, 3))
        self.assertEqual(c['state'], 'complete')
        self.assertTrue(c['initial_complete'])
        self.assertEqual(c['reason_counts'], {'valid_verified': 3})
        again = self.cycle(BASE + 5003)
        self.assertEqual((again['state'], again['processed']), ('monitoring', 3))
        self.assertEqual(self.path.read_bytes(), before)
        with self.state() as db:
            self.assertEqual(db.execute('SELECT prediction_id FROM occurrences ORDER BY prediction_id').fetchall(), [(1,), (2,), (3,)])

    def test_frozen_membership_excludes_new_rows_until_initial_finishes(self):
        self.signal(0)
        self.signal(1)
        first = self.cycle(BASE + 5000, batch_size=1)
        self.signal(2)
        second = self.cycle(BASE + 5001, batch_size=10)
        self.assertEqual((second['frozen_total'], second['frozen_max_id'], second['processed']), (2, 2, 2))
        third = self.cycle(BASE + 5002)
        self.assertEqual((third['processed'], third['processed_frozen']), (3, 2))
        self.assertEqual(third['frozen_asof'], first['frozen_asof'])
        self.assertEqual(third['reason_counts'], {'valid_verified': 2})
        self.assertEqual(third['lifetime_reason_counts'], {'valid_verified': 3})

    def test_empty_source_is_complete_and_newly_pending_row_waits(self):
        empty = self.cycle()
        self.assertTrue(empty['initial_complete'])
        self.signal(0)
        self.source.execute("UPDATE predictions SET status='PENDING',outcome=NULL,exit=NULL")
        self.source.commit()
        pending = self.cycle(BASE + 101)
        self.assertEqual((pending['pending_id'], pending['cursor_id']), (1, 0))
        self.source.execute("UPDATE predictions SET status='CLOSED',outcome='WIN',exit=1.05")
        self.source.commit()
        accepted = self.cycle(BASE + 102)
        self.assertEqual((accepted['processed'], accepted['strict_verified_unique']), (1, 1))

    def test_frozen_asof_not_later_state_controls_not_due(self):
        self.signal()
        first = self.cycle(BASE + 30)
        self.assertEqual(first['reason_counts'], {'not_yet_due': 1})
        self.assertEqual(first['strict_verified_unique'], 0)
        later = self.cycle(BASE + 100)
        self.assertEqual(later['reason_counts'], {'not_yet_due': 1})

    def test_settlement_window_still_open_is_waiting_not_a_quote_hole(self):
        self.signal()
        result = self.cycle(BASE + 60.5)
        self.assertEqual(result['reason_counts'], {'not_yet_due': 1})
        with self.state() as db:
            self.assertEqual(db.execute('SELECT subreason FROM occurrences').fetchone()[0], 'SETTLEMENT_WINDOW_STILL_OPEN')

    def test_valid_tie_is_separate_from_directional_verified_and_loss(self):
        self.signal(exit_price=1.)
        self.source.execute("UPDATE predictions SET outcome='TIE'")
        self.source.commit()
        result = self.cycle()
        self.assertEqual((result['reason_counts'], result['strict_verified_unique']), ({'tie': 1}, 0))
        with self.state() as db:
            self.assertEqual(db.execute('SELECT stored_outcome,price_label_verified FROM occurrences').fetchone(), ('TIE', 1))

    def test_void_missing_stream_and_bad_label_have_distinct_reasons(self):
        for i in range(3):
            self.signal(i)
        self.source.execute("UPDATE predictions SET status='VOID',outcome='MISSING_QUOTE' WHERE id=1")
        self.source.execute('DELETE FROM quotes WHERE ts BETWEEN ? AND ?', (BASE + 1800 - 600, BASE + 1800 + 65))
        self.source.execute("UPDATE predictions SET outcome='LOSS' WHERE id=3")
        self.source.commit()
        result = self.cycle(BASE + 5000)
        self.assertEqual(result['reason_counts'], {'timeout_void': 1, 'quote_missing': 1, 'outcome_integrity': 1})
        self.assertEqual(result['strict_verified_unique'], 0)

    def test_bad_first_exit_is_not_replaced_by_later_favourable_tick(self):
        self.signal(extra=((62, 1.1),))
        self.source.execute('UPDATE quotes SET price=0 WHERE ts=?', (BASE + 61,))
        self.source.commit()
        result = self.cycle()
        self.assertEqual(result['reason_counts'], {'quote_gap': 1})
        self.assertEqual(result['strict_verified_unique'], 0)
        with self.state() as db:
            self.assertEqual(db.execute('SELECT subreason FROM occurrences').fetchone()[0],
                             'INVALID_FIRST_SETTLEMENT_NO_LATER_TICK_SUBSTITUTION')

    def test_future_entry_receipt_and_history_are_not_live_proof(self):
        self.signal(0)
        self.signal(1)
        self.source.execute('UPDATE quotes SET received=? WHERE ts=?', (BASE + 1, BASE))
        self.source.execute("UPDATE quotes SET kind='history' WHERE asset='EURUSD' AND ts=?", (BASE + 1800,))
        self.source.commit()
        result = self.cycle(BASE + 5000)
        self.assertEqual(result['reason_counts'], {'quote_gap': 1, 'history_only_unverifiable': 1})

    def test_legacy_version_remains_explicit_even_when_price_is_verified(self):
        self.signal()
        self.source.execute('UPDATE predictions SET model_version=NULL')
        self.source.commit()
        result = self.cycle()
        self.assertEqual(result['strict_verified_unique'], 1)
        with self.state() as db:
            row = db.execute('SELECT registration_state,model_version FROM occurrences').fetchone()
        self.assertEqual(row, ('legacy_or_other_version_not_mixed_with_current_model_validation', None))
        self.assertFalse(result['profitability_claim'])

    def test_duplicate_occurrences_and_conflicting_copies_reconcile_denominator(self):
        self.signal()
        self.source.execute('INSERT INTO predictions(asset,model,created,due,entry_ts,entry,direction,status,exit,outcome,model_version) '
                            'SELECT asset,model,created,due,entry_ts,entry,direction,status,exit,outcome,model_version FROM predictions')
        self.source.execute('INSERT INTO predictions(asset,model,created,due,entry_ts,entry,direction,status,exit,outcome,model_version) '
                            "SELECT asset,model,created,due,entry_ts,entry,direction,status,exit,'LOSS',model_version FROM predictions WHERE id=1")
        self.source.commit()
        result = self.cycle()
        self.assertEqual((result['processed'], result['unique_forecasts'], result['duplicate_occurrences']), (3, 1, 2))
        self.assertEqual(result['copy_conflict_occurrences'], 1)
        self.assertEqual(result['strict_verified_unique'], 0)
        self.assertEqual(result['reason_counts'], {'valid_verified': 1, 'duplicate': 2})
        self.assertEqual(sum(result['reason_counts'].values()), result['frozen_total'])

    def test_tie_with_wrong_stored_label_is_integrity_failure(self):
        self.signal(exit_price=1.)
        self.source.execute("UPDATE predictions SET outcome='WIN'")
        self.source.commit()
        result = self.cycle()
        self.assertEqual(result['reason_counts'], {'outcome_integrity': 1})

    def test_invalid_key_type_is_classified_not_a_permanent_batch_failure(self):
        self.signal()
        self.source.execute('UPDATE predictions SET asset=?', (b'bad-key',))
        self.source.commit()
        result = self.cycle()
        self.assertTrue(result['initial_complete'])
        self.assertEqual(result['reason_counts'], {'key_mismatch': 1})

    def test_anchor_change_and_deleted_frozen_member_fail_closed(self):
        self.signal(0)
        self.signal(1)
        self.cycle(BASE + 5000, batch_size=1)
        self.source.execute("UPDATE predictions SET outcome='LOSS' WHERE id=1")
        self.source.commit()
        result = self.cycle(BASE + 5001)
        self.assertEqual(result['reason_codes'], ['ARCHIVE_CHECKPOINT_ANCHOR_CHANGED'])
        self.assertEqual(result['processed'], 1)
        self.source.execute("UPDATE predictions SET outcome='WIN' WHERE id=1")
        self.source.execute('DELETE FROM predictions WHERE id=2')
        self.source.commit()
        result = self.cycle(BASE + 5002)
        self.assertEqual(result['reason_codes'], ['ARCHIVE_SOURCE_OR_CLOCK_REWOUND'])

    def test_frozen_denominator_handles_id_gaps_and_detects_late_gap_insertion(self):
        for i in range(3):
            self.signal(i)
        self.source.execute('DELETE FROM predictions WHERE id=2')
        self.source.commit()
        first = self.cycle(BASE + 5000, batch_size=1)
        self.assertEqual((first['frozen_total'], first['frozen_max_id']), (2, 3))
        self.source.execute('INSERT INTO predictions(id,asset,model,created,due,entry_ts,entry,direction,status,exit,outcome,model_version) '
                            'SELECT 2,asset,model,created,due,entry_ts,entry,direction,status,exit,outcome,model_version FROM predictions WHERE id=1')
        self.source.commit()
        rejected = self.cycle(BASE + 5001)
        self.assertEqual(rejected['reason_codes'], ['ARCHIVE_FROZEN_MEMBERSHIP_COUNT_CHANGED'])
        self.assertFalse(rejected['initial_complete'])
        self.assertEqual(rejected['processed'], 1)

    def test_source_file_replacement_cannot_reuse_old_checkpoint(self):
        self.signal()
        self.cycle()
        self.source.close()
        old = self.folder / 'retained.sqlite3'
        self.path.rename(old)
        with closing(sqlite3.connect(self.path)) as other:
            other.executescript(SCHEMA)
            other.commit()
        result = self.cycle(BASE + 101)
        self.assertEqual(result['state'], 'unavailable')
        self.assertEqual(result['reason_codes'], ['ARCHIVE_SOURCE_OR_SCORER_IDENTITY_CHANGED'])

    def test_time_rewind_and_explicit_stop_preserve_checkpoint(self):
        self.signal()
        self.cycle()
        rewound = self.cycle(BASE + 99)
        self.assertEqual(rewound['reason_codes'], ['ARCHIVE_SOURCE_OR_CLOCK_REWOUND'])
        (self.folder / 'archive_audit/stop.request').write_text('stop')
        stopped = self.cycle(BASE + 101)
        self.assertEqual(stopped['state'], 'stopped')

    def test_interrupted_batch_does_not_consume_any_rows(self):
        self.signal(0)
        self.signal(1)
        original = audit._classify
        def delayed(*args):
            time.sleep(.025)
            return original(*args)
        with patch.object(audit, '_classify', delayed):
            result = self.cycle(BASE + 5000, budget_seconds=.01)
        self.assertEqual(result['state'], 'unavailable')
        self.assertEqual(result['reason_codes'], ['ARCHIVE_BATCH_BUDGET_EXCEEDED'])
        self.assertEqual(result['cursor_id'], 0)
        with self.state() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM occurrences').fetchone()[0], 0)
        resumed = self.cycle(BASE + 5001)
        self.assertEqual((resumed['processed'], resumed['strict_verified_unique']), (2, 2))

    def test_write_failure_rolls_back_rows_and_counters_together(self):
        self.signal(0)
        self.signal(1)
        original = audit._store_batch
        def fail(db, meta, rows, verdicts, now, asof, check):
            original(db, meta, rows[:1], verdicts, now, asof, check)
            raise sqlite3.OperationalError('synthetic write failure')
        with patch.object(audit, '_store_batch', fail):
            result = self.cycle(BASE + 5000)
        self.assertEqual((result['state'], result['processed']), ('unavailable', 0))
        with self.state() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM forecast_keys').fetchone()[0], 0)
        self.assertEqual(self.cycle(BASE + 5001)['processed'], 2)

    def test_resource_limit_is_explicit_and_never_a_positive_complete_replay(self):
        self.signal()
        with patch.object(audit, 'MAX_QUOTES_PER_ASSET_BATCH', 2):
            result = self.cycle()
        self.assertTrue(result['initial_complete'])
        self.assertFalse(result['independent_replay_complete'])
        self.assertEqual(result['reason_counts'], {'resource_limit': 1})

    def test_batch_quote_cap_splits_before_rejecting_individual_forecasts(self):
        self.signal(0)
        self.signal(1)
        with patch.object(audit, 'MAX_QUOTES_PER_ASSET_BATCH', 30):
            result = self.cycle(BASE + 5000)
        self.assertEqual(result['reason_counts'], {'valid_verified': 2})
        self.assertEqual(result['strict_verified_unique'], 2)

    def test_optional_runtime_provenance_is_retained_without_becoming_a_label(self):
        self.source.execute('ALTER TABLE predictions ADD COLUMN runtime_run_id TEXT')
        self.signal()
        self.source.execute("UPDATE predictions SET runtime_run_id='test-runtime'")
        self.source.commit()
        self.cycle()
        with self.state() as db:
            self.assertEqual(db.execute('SELECT runtime_run_id FROM occurrences').fetchone()[0], 'test-runtime')

    def test_cli_once_finishes_without_network_and_keeps_progress(self):
        self.signal()
        with patch.object(audit.time, 'time', return_value=BASE + 100):
            code = audit.main(['--folder', str(self.folder), '--once'])
        self.assertEqual(code, 0)
        status = json.loads((self.folder / 'archive_audit/status.json').read_text(encoding='utf-8'))
        self.assertFalse(status['running'])
        self.assertTrue(status['one_shot'])
        self.assertEqual((status['processed'], status['strict_verified_unique']), (1, 1))

    def test_report_and_invalid_parameters(self):
        self.signal()
        result = self.cycle()
        saved = json.loads((self.folder / 'archive_audit/status.json').read_text(encoding='utf-8'))
        self.assertEqual(saved, result)
        report = (self.folder / 'archive_audit/report.md').read_text(encoding='utf-8')
        self.assertIn('фиксированные ID', report)
        self.assertIn('valid_verified', report)
        self.assertIn('не выдаётся за проверку текущей стратегии', report)
        for options in (dict(batch_size=0), dict(batch_size=True), dict(batch_size=513),
                        dict(budget_seconds=0), dict(budget_seconds=float('nan'))):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.cycle(**options)


if __name__ == '__main__':
    unittest.main()
