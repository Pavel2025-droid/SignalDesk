"""Exercise real Windows 8.3 aliases without changing volume configuration."""
import ctypes
from ctypes import wintypes
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from signaldesk import telegram_notify, trade_report


@unittest.skipUnless(os.name == 'nt', 'Windows 8.3 aliases require Windows')
class WindowsPathAliasTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name) / 'SignalDesk long directory for alias regression'
        self.root.mkdir()
        get_short_path = ctypes.WinDLL('kernel32', use_last_error=True).GetShortPathNameW
        get_short_path.argtypes = [wintypes.LPCWSTR, wintypes.LPWSTR, wintypes.DWORD]
        get_short_path.restype = wintypes.DWORD
        size = get_short_path(str(self.root), None, 0)
        if not size:
            self.skipTest('8.3 aliases are unavailable on the temporary volume')
        buffer = ctypes.create_unicode_buffer(size)
        written = get_short_path(str(self.root), buffer, size)
        self.assertGreater(written, 0)
        self.assertLess(written, size)
        self.alias = Path(buffer.value)
        if str(self.alias).casefold() == str(self.root).casefold():
            self.skipTest('8.3 aliases are disabled for the temporary directory')
        self.assertTrue(self.alias.samefile(self.root))

    def database(self, name):
        path = self.root / name / 'analysis.sqlite3'
        path.parent.mkdir()
        path.touch()
        return path

    def test_newest_pointer_selects_exact_database_through_short_alias(self):
        older = self.database('older')
        selected = self.database('selected')
        pointers = self.root / 'pointers'
        pointers.mkdir()
        for name, folder, stamp in (
            ('active_analysis_session.json', older.parent, 100),
            ('active_demo_session.json', self.alias / 'selected', 200),
        ):
            pointer = pointers / name
            pointer.write_text(json.dumps({'folder': str(folder)}), encoding='utf-8')
            os.utime(pointer, (stamp, stamp))
        with patch.object(telegram_notify, 'data_folder', return_value=pointers):
            self.assertEqual(telegram_notify.resolve_source(), selected.resolve())

    def test_discovery_deduplicates_aliases_and_explicit_sources_override_root(self):
        selected = self.database('selected')
        excluded = self.database('excluded')
        short_selected = self.alias / 'selected' / 'analysis.sqlite3'
        self.assertEqual(
            trade_report.discover_sources(self.alias),
            sorted([selected.resolve(), excluded.resolve()], key=lambda path: str(path).casefold()),
        )
        self.assertEqual(
            trade_report.discover_sources(self.root, explicit_sources=[selected, short_selected]),
            [selected.resolve()],
        )


if __name__ == '__main__':
    unittest.main()
