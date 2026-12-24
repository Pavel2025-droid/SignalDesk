"""Preserve native path selection and compatibility without touching user data."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from signaldesk import data_paths


class DataPathTests(unittest.TestCase):
    def test_platform_environment_cases_keep_exact_unresolved_path_and_create_nothing(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            home = root / 'missing-home'
            selected = root / 'данные проекта'
            cases = (
                ('nt', {'LOCALAPPDATA': str(selected)}, selected / 'SignalDesk2_3'),
                ('nt', {}, home / 'AppData' / 'Local' / 'SignalDesk2_3'),
                ('nt', {'LOCALAPPDATA': ''}, Path('SignalDesk2_3')),
                ('nt', {'LOCALAPPDATA': 'relative/../data'}, Path('relative/../data/SignalDesk2_3')),
                ('posix', {'XDG_DATA_HOME': str(selected)}, selected / 'SignalDesk2_3'),
                ('posix', {}, home / '.local' / 'share' / 'SignalDesk2_3'),
                ('posix', {'XDG_DATA_HOME': ''}, Path('SignalDesk2_3')),
                ('posix', {'XDG_DATA_HOME': '~/literal'}, Path('~/literal/SignalDesk2_3')),
            )
            for platform, environment, expected in cases:
                with self.subTest(platform=platform, environment=environment), \
                        patch.object(data_paths, 'os', SimpleNamespace(name=platform, environ=environment)), \
                        patch.object(data_paths.Path, 'home', return_value=home):
                    result = data_paths.data_folder()
                    self.assertEqual(result, expected)
                    self.assertEqual(str(result), str(expected))
                    self.assertEqual(list(root.iterdir()), [])

    def test_telegram_export_preserves_function_and_local_resolver_patch(self):
        from signaldesk import telegram_notify
        self.assertIs(telegram_notify.data_folder, data_paths.data_folder)
        with tempfile.TemporaryDirectory() as temporary, \
                patch.object(telegram_notify, 'data_folder', return_value=Path(temporary)) as selected:
            with self.assertRaisesRegex(ValueError, 'Не найдена активная сессия'):
                telegram_notify.resolve_source()
            self.assertEqual(selected.call_count, 2)
            self.assertEqual(list(Path(temporary).iterdir()), [])

    def test_shared_imports_in_clean_process_require_no_transport_ui_or_writes(self):
        code = '''
import os, sys
def audit(event, args):
    if event.startswith('socket.'):
        raise AssertionError('Network is forbidden in shared imports')
    if event == 'open':
        mode, flags = args[1:3]
        if (isinstance(mode, str) and any(c in mode for c in 'wax+')) or (isinstance(flags, int) and flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)):
            raise AssertionError('Writes are forbidden in shared imports')
sys.addaudithook(audit)
from signaldesk import atomic_files, data_paths
assert callable(atomic_files.atomic_write_text)
assert data_paths.data_folder().name == 'SignalDesk2_3'
assert not any(name in sys.modules for name in (
    'tkinter', 'websocket', 'urllib.request', 'signaldesk.telegram_notify',
    'signaldesk.night_report', 'signaldesk.learning_worker', 'signaldesk.night',
    'signaldesk.live', 'signaldesk.app', 'signaldesk.credentials'))
print('OK')
'''
        with tempfile.TemporaryDirectory() as temporary:
            environment = dict(os.environ, LOCALAPPDATA=temporary, XDG_DATA_HOME=temporary)
            result = subprocess.run([sys.executable, '-B', '-X', 'utf8', '-E', '-s', '-c', code],
                                    cwd=Path(__file__).parents[1], env=environment,
                                    capture_output=True, text=True, timeout=15)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.strip(), 'OK')
            self.assertEqual(list(Path(temporary).iterdir()), [])


if __name__ == '__main__':
    unittest.main()
