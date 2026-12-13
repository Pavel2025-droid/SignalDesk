"""Publish complete JSON through a unique, flushed temporary file.

Readers see either the old or the new file. Flushing before replacement also
reduces the risk of a zero-filled status after a crash; storage hardware and
Windows directory metadata durability remain outside this guarantee.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import tempfile
import time

# A module constant, so tests can exercise the Windows branch on any platform
# without patching ``os.name`` (which breaks ``pathlib`` off Windows).
IS_WINDOWS = os.name == 'nt'


def _replace(source, target):
    # Windows readers/antivirus or another writer can briefly deny a rename.
    # Bound retries; a persistent permission or storage error must propagate.
    for attempt in range(5):
        try:
            os.replace(source, target)
            return
        except PermissionError as error:
            if not IS_WINDOWS or getattr(error, 'winerror', None) not in (5, 32, 33) or attempt == 4:
                raise
            time.sleep(.01 * 2**attempt)


def atomic_json(path, value):
    path = Path(path)
    # Serialize first: invalid values must not disturb the last good status.
    content = json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False)
    descriptor, temporary = tempfile.mkstemp(prefix='.' + path.name + '.',
                                            suffix='.tmp', dir=path.parent)
    try:
        with os.fdopen(descriptor, 'w', encoding='utf-8', newline='\n') as stream:
            descriptor = None
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        _replace(temporary, path)
    finally:
        if descriptor is not None:
            os.close(descriptor)
        Path(temporary).unlink(missing_ok=True)
