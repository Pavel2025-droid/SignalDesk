"""Crash-boundary checks use temporary files, never user status or databases."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from signaldesk import atomic_status


class AtomicStatusTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.target = self.root / 'status.json'
        self.target.write_text('{"previous": true}', encoding='utf-8')

    def test_complete_utf8_payload_is_flushed_before_replacing_previous_status(self):
        events = []
        real_sync, real_replace = atomic_status.os.fsync, atomic_status.os.replace

        def sync(descriptor):
            events.append('sync')
            return real_sync(descriptor)

        def replace(source, target):
            self.assertEqual(events, ['sync'])
            self.assertEqual(json.loads(Path(source).read_text(encoding='utf-8')), {'state': 'готово'})
            self.assertEqual(json.loads(self.target.read_text()), {'previous': True})
            events.append('replace')
            return real_replace(source, target)

        with patch.object(atomic_status.os, 'fsync', side_effect=sync), \
             patch.object(atomic_status.os, 'replace', side_effect=replace):
            atomic_status.atomic_json(self.target, {'state': 'готово'})
        self.assertEqual(events, ['sync', 'replace'])
        self.assertEqual(json.loads(self.target.read_text(encoding='utf-8')), {'state': 'готово'})
        self.assertEqual(list(self.root.iterdir()), [self.target])

    def test_failed_flush_preserves_last_good_status_and_cleans_temporary(self):
        previous = self.target.read_bytes()
        with patch.object(atomic_status.os, 'fsync', side_effect=OSError('disk error')), \
             self.assertRaises(OSError):
            atomic_status.atomic_json(self.target, {'new': True})
        self.assertEqual(self.target.read_bytes(), previous)
        self.assertEqual(list(self.root.iterdir()), [self.target])

    def test_failed_replace_preserves_last_good_status_and_cleans_temporary(self):
        previous = self.target.read_bytes()
        with patch.object(atomic_status.os, 'replace', side_effect=PermissionError('locked')), \
             self.assertRaises(PermissionError):
            atomic_status.atomic_json(self.target, {'new': True})
        self.assertEqual(self.target.read_bytes(), previous)
        self.assertEqual(list(self.root.iterdir()), [self.target])

    def test_invalid_nonfinite_json_never_disturbs_last_good_status(self):
        previous = self.target.read_bytes()
        with self.assertRaises(ValueError):
            atomic_status.atomic_json(self.target, {'value': float('nan')})
        self.assertEqual(self.target.read_bytes(), previous)
        self.assertEqual(list(self.root.iterdir()), [self.target])

    def test_concurrent_writers_use_distinct_temporary_files(self):
        barrier = threading.Barrier(2)
        paths = []
        guard = threading.Lock()
        real_replace = atomic_status.os.replace

        def replace(source, target):
            with guard:
                first_attempt = str(source) not in paths
                if first_attempt:
                    paths.append(str(source))
            if first_attempt:
                barrier.wait(timeout=5)
            return real_replace(source, target)

        with patch.object(atomic_status.os, 'replace', side_effect=replace), \
             ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(atomic_status.atomic_json, self.target, {'writer': index}) for index in range(2)]
            for future in futures:
                future.result(timeout=10)
        self.assertEqual(len(set(paths)), 2)
        self.assertIn(json.loads(self.target.read_text())['writer'], (0, 1))
        self.assertEqual(list(self.root.iterdir()), [self.target])

    def test_windows_sharing_violation_is_retried_with_a_short_bound(self):
        sharing_error = PermissionError('temporary sharing violation')
        sharing_error.winerror = 32
        real_replace = atomic_status.os.replace
        calls = []

        def replace(source, target):
            calls.append(source)
            if len(calls) == 1:
                raise sharing_error
            return real_replace(source, target)

        with patch.object(atomic_status, 'IS_WINDOWS', True), \
             patch.object(atomic_status.os, 'replace', side_effect=replace), \
             patch.object(atomic_status.time, 'sleep') as sleeper:
            atomic_status.atomic_json(self.target, {'new': True})
        sleeper.assert_called_once_with(.01)
        self.assertEqual(len(calls), 2)
        self.assertEqual(json.loads(self.target.read_text()), {'new': True})

    def test_persistent_windows_sharing_violation_has_finite_retries(self):
        sharing_error = PermissionError('persistent sharing violation')
        sharing_error.winerror = 32
        previous = self.target.read_bytes()
        with patch.object(atomic_status, 'IS_WINDOWS', True), \
             patch.object(atomic_status.os, 'replace', side_effect=sharing_error) as replacement, \
             patch.object(atomic_status.time, 'sleep') as sleeper, self.assertRaises(PermissionError):
            atomic_status.atomic_json(self.target, {'new': True})
        self.assertEqual(replacement.call_count, 5)
        self.assertAlmostEqual(sum(call.args[0] for call in sleeper.call_args_list), .15)
        self.assertEqual(self.target.read_bytes(), previous)
        self.assertEqual(list(self.root.iterdir()), [self.target])

    def test_sharing_violation_is_not_retried_off_windows(self):
        sharing_error = PermissionError('permission denied')
        sharing_error.winerror = 32
        previous = self.target.read_bytes()
        with patch.object(atomic_status, 'IS_WINDOWS', False), \
             patch.object(atomic_status.os, 'replace', side_effect=sharing_error) as replacement, \
             patch.object(atomic_status.time, 'sleep') as sleeper, self.assertRaises(PermissionError):
            atomic_status.atomic_json(self.target, {'new': True})
        self.assertEqual(replacement.call_count, 1)
        sleeper.assert_not_called()
        self.assertEqual(self.target.read_bytes(), previous)
        self.assertEqual(list(self.root.iterdir()), [self.target])


if __name__ == '__main__':
    unittest.main()
