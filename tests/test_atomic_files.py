"""Text publication keeps its existing bytes, failure and cleanup contract."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from signaldesk import atomic_files


class AtomicTextTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.target = self.root / 'report.md'
        self.target.write_bytes(b'previous report\n')
        self.previous = self.target.read_bytes()

    def test_flushed_utf8_lf_text_replaces_previous_only_after_sync(self):
        content = 'Отчёт\n🟢 готово\n'
        expected = content.encode('utf-8')
        real_sync, real_replace = atomic_files.os.fsync, atomic_files.os.replace
        events = []

        def sync(descriptor):
            events.append('sync')
            self.assertEqual(self.target.read_bytes(), self.previous)
            temporary = [path for path in self.root.iterdir() if path != self.target]
            self.assertEqual(len(temporary), 1)
            self.assertEqual(temporary[0].read_bytes(), expected)
            return real_sync(descriptor)

        def replace(source, target):
            self.assertEqual(events, ['sync'])
            self.assertEqual(Path(source).parent, self.root)
            self.assertEqual(Path(source).read_bytes(), expected)
            events.append('replace')
            return real_replace(source, target)

        with patch.object(atomic_files.os, 'fsync', side_effect=sync), \
                patch.object(atomic_files.os, 'replace', side_effect=replace):
            self.assertIsNone(atomic_files.atomic_write_text(self.target, content))
        self.assertEqual(events, ['sync', 'replace'])
        self.assertEqual(self.target.read_bytes(), expected)
        self.assertEqual(list(self.root.iterdir()), [self.target])

    def test_failed_flush_preserves_old_report_and_removes_temporary(self):
        with patch.object(atomic_files.os, 'fsync', side_effect=OSError('disk error')), \
                patch.object(atomic_files.os, 'replace') as replacement, self.assertRaises(OSError):
            atomic_files.atomic_write_text(self.target, 'new report')
        replacement.assert_not_called()
        self.assertEqual(self.target.read_bytes(), self.previous)
        self.assertEqual(list(self.root.iterdir()), [self.target])

    def test_failed_replace_keeps_old_report_and_does_not_add_retry(self):
        error = PermissionError('sharing violation')
        error.winerror = 32
        with patch.object(atomic_files.os, 'replace', side_effect=error) as replacement, \
                self.assertRaises(PermissionError) as raised:
            atomic_files.atomic_write_text(self.target, 'new report')
        self.assertIs(raised.exception, error)
        replacement.assert_called_once()
        self.assertEqual(self.target.read_bytes(), self.previous)
        self.assertEqual(list(self.root.iterdir()), [self.target])

    def test_cleanup_error_does_not_replace_original_failure(self):
        error = OSError('replace failed')
        with patch.object(atomic_files.os, 'replace', side_effect=error), \
                patch.object(atomic_files.Path, 'unlink', side_effect=PermissionError('cleanup denied')), \
                self.assertRaises(OSError) as raised:
            atomic_files.atomic_write_text(self.target, 'new report')
        self.assertIs(raised.exception, error)
        self.assertEqual(self.target.read_bytes(), self.previous)
        temporary = [path for path in self.root.iterdir() if path != self.target]
        self.assertEqual(len(temporary), 1)
        self.assertEqual(temporary[0].read_bytes(), b'new report')

    def test_invalid_content_cleans_temporary_without_disturbing_previous(self):
        with self.assertRaises(TypeError):
            atomic_files.atomic_write_text(self.target, None)
        self.assertEqual(self.target.read_bytes(), self.previous)
        self.assertEqual(list(self.root.iterdir()), [self.target])

    def test_missing_parent_is_not_created(self):
        destination = self.root / 'missing' / 'report.md'
        with self.assertRaises(FileNotFoundError):
            atomic_files.atomic_write_text(destination, 'new report')
        self.assertFalse(destination.parent.exists())
        self.assertEqual(list(self.root.iterdir()), [self.target])

    def test_legacy_report_export_is_shared_writer(self):
        from signaldesk.night_report import _atomic_write
        self.assertIs(_atomic_write, atomic_files.atomic_write_text)
        _atomic_write(str(self.target), 'совместимый импорт\n')
        self.assertEqual(self.target.read_bytes(), 'совместимый импорт\n'.encode('utf-8'))


if __name__ == '__main__':
    unittest.main()
