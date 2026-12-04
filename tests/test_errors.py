"""Diagnostic codes are stable and logs exclude exception payloads and paths."""
import logging
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from signaldesk import errors


class ErrorCodeTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.old_handler = errors._handler
        self.old_path = errors._log_path
        if self.old_handler is not None:
            errors._logger.removeHandler(self.old_handler)
        errors._handler = None
        errors._log_path = None
        self.addCleanup(self.restore_logger)

    def restore_logger(self):
        if errors._handler is not None:
            errors._logger.removeHandler(errors._handler)
            errors._handler.close()
        errors._handler = self.old_handler
        errors._log_path = self.old_path
        if self.old_handler is not None:
            errors._logger.addHandler(self.old_handler)
        self.directory.cleanup()

    def test_all_codes_have_fix_and_registry_is_read_only(self):
        self.assertEqual(set(errors.ERROR_CODES), set(errors.ERROR_FIXES))
        for code, message in errors.ERROR_CODES.items():
            with self.subTest(code=code):
                self.assertRegex(code, r'^SD-[A-Z]+-\d{3}$')
                self.assertTrue(message)
                self.assertTrue(errors.ERROR_FIXES[code])
                self.assertIn(code, errors.error_text(code))
        with self.assertRaises(TypeError):
            errors.ERROR_CODES['new'] = 'new'

    def test_unknown_codes_and_exception_attributes_are_not_echoed(self):
        secret = 'sk-private-secret'
        self.assertNotIn(secret, errors.error_text(secret))
        self.assertIn('SD-UI-999', errors.error_text(secret))
        error = RuntimeError(secret)
        error.code = secret
        self.assertEqual(errors.exception_code(error, 'SD-CHART-001'), 'SD-CHART-001')
        error.code = 'SD-DB-001'
        self.assertEqual(errors.exception_code(error, 'SD-START-002'), 'SD-DB-001')

    def test_log_is_opt_in(self):
        with patch.object(errors._logger, 'error') as write:
            text = errors.record_error('SD-PAPER-001', ValueError('private'))
        write.assert_not_called()
        self.assertIn('SD-PAPER-001', text)
        self.assertEqual(errors.read_error_log(), '')

    def test_log_records_code_type_and_frame_without_exception_text(self):
        path = errors.setup_error_log(self.directory.name)
        secret = 'sk-private-api-key'
        try:
            raise ValueError('payload=' + secret + ' C:\\Users\\private-user\\secret.json')
        except ValueError as exc:
            text = errors.record_error('SD-API-401', exc)
        content = path.read_text(encoding='utf-8')
        self.assertIn('SD-API-401', content)
        self.assertIn('type=ValueError', content)
        self.assertIn('test_errors.py:', content)
        self.assertNotIn(secret, content + text)
        self.assertNotIn('private-user', content + text)
        self.assertNotIn('payload=', content)
        self.assertNotIn(str(Path(__file__).parent), content)
        self.assertRegex(content, r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z')

    def test_record_error_never_formats_exception_or_raises_on_log_failure(self):
        class SecretError(Exception):
            def __str__(self):
                raise AssertionError('Exception contents must not be read')
        errors.setup_error_log(self.directory.name)
        with patch.object(errors._logger, 'error', side_effect=OSError('private')):
            text = errors.record_error('SD-NEWS-001', SecretError('sk-private'))
        self.assertIn('SD-NEWS-001', text)

    def test_log_rotates_and_reader_is_bounded(self):
        path = errors.setup_error_log(self.directory.name)
        errors._handler.maxBytes = 180
        for _ in range(20):
            errors.record_error('SD-CHART-001', RuntimeError())
        self.assertTrue(Path(str(path) + '.1').exists())
        self.assertFalse(Path(str(path) + '.4').exists())
        path.write_bytes(b'x' * (errors.MAX_LOG_READ_BYTES + 30) + b'\nlast line\n')
        self.assertLessEqual(len(errors.read_error_log().encode('utf-8')), errors.MAX_LOG_READ_BYTES)
        self.assertTrue(errors.read_error_log().endswith('last line\n'))

    def test_logging_setup_error_is_visible_to_caller(self):
        with patch.object(Path, 'mkdir', side_effect=PermissionError('private-path')):
            with self.assertRaises(OSError):
                errors.setup_error_log(self.directory.name)


if __name__ == '__main__':
    unittest.main()
