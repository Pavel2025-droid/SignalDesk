"""Pre-review gate: lint and run the whole test suite from the project root.

Usage: python scripts/check.py
Exit code 0 only if every step passed. Run it before asking a reviewer model to
read a diff, and again after every fix.
"""
from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TARGETS = ('signaldesk', 'tests', 'run.py', 'build_release.py', 'scripts')


def run(title, command):
    print(f'\n=== {title} ===', flush=True)
    result = subprocess.run(command, cwd=ROOT)
    print(f'--- {title}: {"OK" if result.returncode == 0 else "FAILED"}', flush=True)
    return result.returncode == 0


def main():
    results = []
    ruff = shutil.which('ruff')
    if ruff:
        results.append(run('ruff', [ruff, 'check', *TARGETS]))
    else:
        print('ruff not found; skipping lint (pip install ruff).', file=sys.stderr)
    results.append(run('unit tests', [sys.executable, '-B', '-X', 'utf8', '-s',
                                      '-m', 'unittest', 'discover', '-s', 'tests']))
    if not all(results):
        print('\nCHECK FAILED: do not request a review yet.', file=sys.stderr)
        return 1
    print('\nCHECK PASSED: the diff is ready for review.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
