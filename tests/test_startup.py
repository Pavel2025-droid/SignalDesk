"""Startup failures remain visible even when pythonw has no console."""
import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import Mock, patch


SPEC = importlib.util.spec_from_file_location('signaldesk_entry_point', Path(__file__).parents[1] / 'run.py')
entry = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(entry)


class StartupTests(unittest.TestCase):
    def setUp(self):
        self.logger = patch('signaldesk.errors.setup_error_log').start()
        self.show = patch.object(entry, '_show_startup_error').start()
        self.app = Mock()
        self.factory = Mock(return_value=self.app)
        self.module = types.ModuleType('signaldesk.app')
        self.module.App = self.factory
        patch.dict(sys.modules, {'signaldesk.app': self.module}).start()
        self.addCleanup(patch.stopall)

    def test_success_starts_one_mainloop(self):
        self.assertEqual(entry.main(), 0)
        self.factory.assert_called_once_with()
        self.app.mainloop.assert_called_once_with()
        self.show.assert_not_called()

    def test_database_startup_failure_has_database_code_without_exception_text(self):
        error = RuntimeError('sk-private-value-that-must-not-be-shown')
        error.code = 'SD-DB-001'
        self.factory.side_effect = error
        self.assertEqual(entry.main(), 1)
        message = self.show.call_args.args[0]
        self.assertIn('SD-DB-001', message)
        self.assertNotIn('sk-private', message)

    def test_unknown_failure_shows_startup_code(self):
        self.app.mainloop.side_effect = RuntimeError('private-data')
        self.assertEqual(entry.main(), 1)
        self.assertIn('SD-START-002', self.show.call_args.args[0])
        self.assertNotIn('private-data', self.show.call_args.args[0])

    def test_logging_failure_is_visible_and_does_not_block_application(self):
        self.logger.side_effect = OSError('private-path')
        self.assertEqual(entry.main(), 0)
        self.assertIn('SD-LOG-001', self.show.call_args.args[0])
        self.app.mainloop.assert_called_once()


if __name__ == '__main__':
    unittest.main()
