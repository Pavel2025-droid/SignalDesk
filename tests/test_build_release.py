"""Exercise the source ZIP builder without running its Windows installer."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import build_release as release


class BuildReleaseTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def test_default_archive_name_tracks_the_current_version(self):
        output = self.root / 'fake-result.zip'
        output.write_bytes(b'archive fixture')
        with patch.object(release, '__version__', '9.8.7'), \
             patch.object(release, 'build_release', return_value=output) as builder, \
             patch('sys.argv', ['build_release.py']), patch('builtins.print'):
            release.main()
        self.assertEqual(builder.call_args.args[1], Path('release/SignalDesk_PC_Windows_9_8_7.zip'))

    def create_package(self):
        for name in release.ROOT_FILES:
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b'# fixture\r\n')
        modules = self.root / 'signaldesk'
        modules.mkdir()
        for name in ('app', 'core', 'analysis', 'assistant_ui', 'credentials', 'errors',
                     'chart', 'live', 'live_store', 'market_ui', 'instance', 'atomic_status'):
            (modules / (name + '.py')).write_bytes(b'# offline module fixture\n')

    def test_manifest_matches_all_packaged_bytes_and_new_runtime_helper_is_included(self):
        self.create_package()
        output = release.build_release(self.root, self.root / 'release.zip')
        with zipfile.ZipFile(output) as archive:
            self.assertIn('SignalDesk_PC/signaldesk/atomic_status.py', archive.namelist())
            manifest = archive.read('SignalDesk_PC/MANIFEST.sha256')
            info = json.loads(archive.read('SignalDesk_PC/BUILD_INFO.json'))
            self.assertEqual(info['version'], release.__version__)
            self.assertEqual(info['source_manifest_sha256'], hashlib.sha256(manifest).hexdigest())
            for line in manifest.decode('ascii').splitlines():
                checksum, name = line.split('  ', 1)
                self.assertEqual(checksum, hashlib.sha256(archive.read('SignalDesk_PC/' + name)).hexdigest())

    def test_broken_windows_launcher_line_endings_fail_before_writing_archive(self):
        self.create_package()
        (self.root / 'INSTALL.cmd').write_bytes(b'@echo off\n')
        output = self.root / 'release.zip'
        with self.assertRaisesRegex(ValueError, 'CRLF'):
            release.build_release(self.root, output)
        self.assertFalse(output.exists())


if __name__ == '__main__':
    unittest.main()
