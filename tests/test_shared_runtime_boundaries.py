"""Architectural boundaries and installed-package behavior on isolated fixtures."""
import ast
import hashlib
import json
from pathlib import Path
import posixpath
import re
import subprocess
import sys
import tempfile
import unittest
import zipfile

import build_release
from signaldesk import data_paths
from signaldesk.runtime_provenance import capture_runtime


ROOT = Path(__file__).resolve().parents[1]
HELPERS = ('data_paths', 'atomic_files', 'model_artifacts')


class SharedRuntimeBoundaryTests(unittest.TestCase):
    def test_helpers_import_in_fresh_process_without_app_transports_or_workers(self):
        code = '''
import importlib, json, sys
sys.path.insert(0, sys.argv[1])
def block_network(event, args):
    if event in ('socket.connect', 'socket.bind', 'socket.getaddrinfo'):
        raise AssertionError('Network is forbidden in an import check')
sys.addaudithook(block_network)
for name in ('data_paths', 'atomic_files', 'model_artifacts'):
    importlib.import_module('signaldesk.' + name)
forbidden = ('signaldesk.telegram_notify', 'signaldesk.night_report',
             'signaldesk.learning_worker', 'signaldesk.app',
             'signaldesk.continuous_analysis', 'tkinter')
assert not any(name in sys.modules for name in forbidden)
print(json.dumps({'helpers': 3, 'heavy_dependencies_loaded': False}))
'''
        with tempfile.TemporaryDirectory() as folder:
            result = subprocess.run([sys.executable, '-B', '-I', '-c', code, str(ROOT)],
                                    cwd=folder, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(json.loads(result.stdout)['heavy_dependencies_loaded'])

    def test_consumers_do_not_get_shared_operations_from_large_subsystems(self):
        disallowed = {'telegram_notify': {'data_folder'},
                      'night_report': {'_atomic_write'},
                      'learning_worker': {'_load_artifact', '_model_path'}}
        for path in (ROOT / 'signaldesk').glob('*.py'):
            tree = ast.parse(path.read_text(encoding='utf-8-sig'))
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and node.level == 1:
                    with self.subTest(module=path.name, imported=node.module):
                        self.assertFalse(disallowed.get(node.module, set()) &
                                         {alias.name for alias in node.names})

    def test_future_provenance_includes_helpers_without_rewriting_old_records(self):
        with tempfile.TemporaryDirectory() as folder:
            first = capture_runtime(folder, {'path': data_paths.data_folder}, now=1000)
            original = Path(folder) / ('runtime_' + first['runtime_id'] + '.json')
            content = original.read_bytes()
            second = capture_runtime(folder, {'path': data_paths.data_folder}, now=1001)
            self.assertNotEqual(first['runtime_id'], second['runtime_id'])
            self.assertEqual(original.read_bytes(), content)
            sources = second['startup_disk_sources']
            for helper in HELPERS:
                path = (ROOT / 'signaldesk' / (helper + '.py')).resolve()
                self.assertEqual(sources[str(path)]['sha256'],
                                 hashlib.sha256(path.read_bytes()).hexdigest())
            self.assertFalse(second['historical_backfill'])

    def test_windows_package_contains_helpers_docs_and_imports_after_extraction(self):
        with tempfile.TemporaryDirectory() as folder:
            temporary = Path(folder)
            output = build_release.build_release(ROOT, temporary / 'package.zip')
            with zipfile.ZipFile(output) as archive:
                names = set(archive.namelist())
                for name in ('docs/README.md', 'docs/ARCHITECTURE.md',
                             *(f'signaldesk/{helper}.py' for helper in HELPERS)):
                    self.assertIn('SignalDesk_PC/' + name, names)
                for document in ('README.md', 'docs/README.md', 'docs/ARCHITECTURE.md'):
                    content = archive.read('SignalDesk_PC/' + document).decode('utf-8')
                    for link in re.findall(r'\]\(([^)]+)\)', content):
                        if link.startswith(('http:', 'https:', '#')):
                            continue
                        target = posixpath.normpath(posixpath.join(posixpath.dirname(document),
                                                                  link.split('#')[0]))
                        with self.subTest(document=document, link=link):
                            self.assertIn('SignalDesk_PC/' + target, names)
                self.assertIsNone(archive.testzip())
                self.assertFalse(any(name.endswith(('.har', '.env')) for name in names))
                allowed_sqlite = {'SignalDesk_PC/' + name for name in build_release.REPORT_FILES
                                  if name.endswith('.sqlite3')}
                self.assertLessEqual({name for name in names if name.endswith('.sqlite3')}, allowed_sqlite)
                archive.extractall(temporary / 'unpacked')
            package = temporary / 'unpacked/SignalDesk_PC'
            code = '''
import sys
sys.path.insert(0, sys.argv[1])
from signaldesk.data_paths import data_folder
from signaldesk.atomic_files import atomic_write_text
from signaldesk.model_artifacts import model_path, load_artifact
from pathlib import Path
assert model_path(Path('learning'), 'safe-id') == Path('learning/models/safe-id.json')
assert callable(data_folder) and callable(atomic_write_text) and callable(load_artifact)
'''
            result = subprocess.run([sys.executable, '-B', '-I', '-c', code, str(package)],
                                    cwd=temporary, capture_output=True, text=True, timeout=20)
            self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == '__main__':
    unittest.main()
