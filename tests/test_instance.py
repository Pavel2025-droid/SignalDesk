import errno
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from signaldesk.instance import InstanceLock


class InstanceLockTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.path = Path(self.folder.name) / 'nested' / 'desktop.lock'

    def test_second_lock_is_busy_then_can_acquire_after_release(self):
        first, second = InstanceLock(self.path), InstanceLock(self.path)
        self.addCleanup(first.close)
        self.addCleanup(second.close)
        self.assertTrue(first.acquire())
        self.assertTrue(first.acquire())
        self.assertFalse(second.acquire())
        first.close()
        self.assertTrue(second.acquire())
        self.assertFalse(first.acquire())
        second.close()
        self.assertTrue(first.acquire())
        self.assertEqual(self.path.stat().st_size, 1)

    def test_close_is_idempotent_and_existing_file_does_not_block(self):
        lock = InstanceLock(self.path)
        self.addCleanup(lock.close)
        lock.close()
        self.path.parent.mkdir(parents=True)
        self.path.write_bytes(b'\0')
        self.assertTrue(lock.acquire())
        lock.close()
        lock.close()
        self.assertTrue(lock.acquire())

    def test_open_and_noncontention_lock_errors_propagate(self):
        lock = InstanceLock(self.path)
        self.addCleanup(lock.close)
        with patch('signaldesk.instance.os.open', side_effect=PermissionError(errno.EACCES, 'denied')):
            with self.assertRaises(PermissionError):
                lock.acquire()
        with patch('signaldesk.instance._try_lock', side_effect=OSError(errno.EIO, 'io failure')):
            with self.assertRaises(OSError):
                lock.acquire()
        self.assertTrue(lock.acquire())

    def test_subprocess_contention_and_exit_release(self):
        parent = InstanceLock(self.path)
        self.addCleanup(parent.close)
        source_root = Path(__file__).resolve().parents[1]
        code = (
            'import json,os,sys; from signaldesk.instance import InstanceLock; '
            'lock=InstanceLock(sys.argv[1]); print(json.dumps(lock.acquire()),flush=True); '
            'os._exit(0)'
        )

        def child_result():
            result = subprocess.run([sys.executable, '-E', '-s', '-c', code, str(self.path)],
                                    cwd=source_root, capture_output=True, text=True,
                                    check=True, timeout=20)
            return json.loads(result.stdout)

        self.assertTrue(parent.acquire())
        self.assertFalse(child_result())
        parent.close()
        self.assertTrue(child_result())
        # Child uses os._exit without close(); OS must release its lock.
        self.assertTrue(parent.acquire())


if __name__ == '__main__':
    unittest.main()
