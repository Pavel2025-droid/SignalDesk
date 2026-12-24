"""Immutable model loading keeps its existing registration and integrity rules."""
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from signaldesk import learning_worker, model_artifacts
from test_learning_model import samples, train


class ModelArtifactTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # A persisted artifact has JSON object keys, including class counts.
        cls.fitted = json.loads(json.dumps(train(samples())))
        if cls.fitted['state'] != 'trained':
            raise AssertionError('The real model fixture must be trained')
        cls.fitted['prospective_not_before'] = cls.fitted['model']['created_at'] + 1

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.folder = Path(temporary.name)
        (self.folder / 'models').mkdir()
        self.artifact = copy.deepcopy(self.fitted)
        self.model_id = self.artifact['model']['candidate_id']
        self.path = self.folder / 'models' / (self.model_id + '.json')

    def write(self, artifact=None, *, content=None):
        if content is None:
            content = json.dumps(self.artifact if artifact is None else artifact,
                                 sort_keys=True).encode('utf-8')
        self.path.write_bytes(content)
        return hashlib.sha256(content).hexdigest()

    def test_roundtrip_keeps_artifact_bytes_and_model_identity(self):
        checksum = self.write()
        before = self.path.read_bytes(), self.path.stat().st_mtime_ns
        for load in (model_artifacts.load_artifact, learning_worker._load_artifact):
            with self.subTest(api=load.__module__):
                result = load(self.folder, self.model_id, checksum)
                self.assertEqual(result, self.artifact)
                self.assertEqual(result['model']['candidate_id'], self.model_id)
                self.assertEqual(result['model']['model_hash'], self.artifact['model']['model_hash'])
                self.assertFalse(result['eligible_for_live'] or result['trading_enabled'])
                self.assertEqual((self.path.read_bytes(), self.path.stat().st_mtime_ns), before)
        self.assertEqual(learning_worker._model_path(self.folder, self.model_id), self.path)

    def test_identifier_boundaries_and_invalid_names_keep_error_code(self):
        for value in ('x', 'A' * 128, '_-0'):
            self.assertEqual(model_artifacts.model_path(self.folder, value),
                             self.folder / 'models' / (value + '.json'))
        for value in (None, True, 1, '', '../outside', '/outside', 'x/y', 'x\\y',
                      'x.json', 'A' * 129, 'x\x00'):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, '^MODEL_ARTIFACT_ID_INVALID$'):
                model_artifacts.model_path(self.folder, value)

    def test_hash_is_required_before_json_or_model_read(self):
        self.write(content=b'not JSON')
        with self.assertRaisesRegex(ValueError, '^MODEL_ARTIFACT_INTEGRITY$'):
            model_artifacts.load_artifact(self.folder, self.model_id, '0' * 64)
        self.assertEqual(self.path.read_bytes(), b'not JSON')

    def test_candidate_identity_must_match_named_artifact(self):
        wrong = copy.deepcopy(self.artifact)
        wrong['model']['candidate_id'] = 'another-candidate'
        for artifact in (wrong, dict(self.artifact, model=None), {}):
            with self.subTest(artifact=bool(artifact)):
                checksum = self.write(artifact)
                with self.assertRaisesRegex(ValueError, '^MODEL_ARTIFACT_INTEGRITY$'):
                    model_artifacts.load_artifact(self.folder, self.model_id, checksum)

    def test_size_boundary_remains_two_million_bytes(self):
        content = json.dumps(self.artifact).encode('utf-8')
        content += b' ' * (2_000_000 - len(content))
        checksum = self.write(content=content)
        self.assertEqual(model_artifacts.load_artifact(self.folder, self.model_id, checksum), self.artifact)
        checksum = self.write(content=content + b' ')
        with self.assertRaisesRegex(ValueError, '^MODEL_ARTIFACT_INTEGRITY$'):
            model_artifacts.load_artifact(self.folder, self.model_id, checksum)

    def test_registration_boundary_rejects_missing_nonfinite_equal_and_earlier(self):
        created = self.artifact['model']['created_at']
        for barrier in (None, True, float('nan'), float('inf'), -float('inf'), created, created - 1):
            with self.subTest(barrier=barrier):
                checksum = self.write(dict(self.artifact, prospective_not_before=barrier))
                with self.assertRaisesRegex(ValueError, '^MODEL_REGISTRATION_BARRIER_INVALID$'):
                    model_artifacts.load_artifact(self.folder, self.model_id, checksum)
        artifact = copy.deepcopy(self.artifact)
        artifact.pop('prospective_not_before')
        checksum = self.write(artifact)
        with self.assertRaisesRegex(ValueError, '^MODEL_REGISTRATION_BARRIER_INVALID$'):
            model_artifacts.load_artifact(self.folder, self.model_id, checksum)

    def test_frozen_model_validation_is_still_required(self):
        self.artifact['model']['weights'][0] += .01
        checksum = self.write()
        with self.assertRaisesRegex(ValueError, '^Shadow model fingerprint mismatch$'):
            model_artifacts.load_artifact(self.folder, self.model_id, checksum)

    def test_missing_file_keeps_filesystem_error(self):
        with self.assertRaises(FileNotFoundError):
            model_artifacts.load_artifact(self.folder, self.model_id, '0' * 64)

    def test_capture_import_avoids_worker_telegram_and_file_writes(self):
        root = str(Path(__file__).resolve().parents[1])
        code = '''
import os, sys
sys.path.insert(0, sys.argv[1])
def guard(event, args):
    if event.startswith('socket.') or event in ('os.mkdir', 'os.remove', 'os.rename', 'os.rmdir', 'os.link'):
        raise AssertionError('Import attempted side effects: ' + event)
    if event == 'open' and isinstance(args[2], int) and args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT):
        raise AssertionError('Import attempted a file write')
sys.addaudithook(guard)
import signaldesk.shadow_live
for name in ('signaldesk.learning_worker', 'signaldesk.telegram_notify', 'signaldesk.night_report', 'tkinter'):
    assert name not in sys.modules, name
print('isolated-import-ok')
'''
        environment = dict(os.environ, LOCALAPPDATA=str(self.folder / 'windows-data'),
                           XDG_DATA_HOME=str(self.folder / 'xdg-data'))
        result = subprocess.run([sys.executable, '-B', '-X', 'utf8', '-E', '-s', '-c', code, root],
                                cwd=self.folder, env=environment, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), 'isolated-import-ok')
        self.assertFalse((self.folder / 'windows-data').exists())
        self.assertFalse((self.folder / 'xdg-data').exists())


if __name__ == '__main__':
    unittest.main()
