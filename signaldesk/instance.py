"""OS-backed desktop instance lock; an old lock file never means a busy app."""
import errno
import os
from pathlib import Path
import threading


def _try_lock(handle):
    handle.seek(0)
    try:
        if os.name == 'nt':
            import msvcrt
            # Windows permits locking a byte beyond EOF. Lock before creating
            # the sentinel byte so simultaneous first starts cannot race on it.
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        winerror = getattr(error, 'winerror', None)
        if winerror is not None:
            if winerror in (32, 33):  # Sharing/lock violation, not access denied.
                return False
        elif error.errno in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
            return False
        raise
    return True


def _unlock(handle):
    handle.seek(0)
    if os.name == 'nt':
        import msvcrt
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        import fcntl
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


class InstanceLock:
    """Hold a nonblocking lock until close() or process termination.

    This class creates a persistent one-byte file, but ownership comes only
    from the operating system's lock, never from file existence or a PID.
    Permission and I/O errors propagate to the caller.
    """
    def __init__(self, path):
        self.path = Path(path)
        self._handle = None
        self._guard = threading.Lock()

    def acquire(self):
        with self._guard:
            if self._handle is not None:
                return True
            self.path.parent.mkdir(parents=True, exist_ok=True)
            descriptor = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
            try:
                handle = os.fdopen(descriptor, 'r+b', buffering=0)
            except BaseException:
                os.close(descriptor)
                raise
            locked = False
            try:
                locked = _try_lock(handle)
                if not locked:
                    handle.close()
                    return False
                handle.seek(0, os.SEEK_END)
                if handle.tell() == 0:
                    handle.seek(0)
                    handle.write(b'\0')
                handle.seek(0)
                self._handle = handle
                return True
            except BaseException:
                try:
                    if locked:
                        _unlock(handle)
                finally:
                    handle.close()
                raise

    def close(self):
        with self._guard:
            handle, self._handle = self._handle, None
            if handle is not None:
                try:
                    _unlock(handle)
                finally:
                    handle.close()
