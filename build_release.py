"""Build a source-based Windows installer ZIP from a strict file allowlist."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import zipfile

from signaldesk import __version__


ROOT_FILES = (
    'INSTALL.cmd', 'install.ps1', 'START_WINDOWS.bat', 'run.py', 'requirements.txt',
    'README.md', 'CHANGELOG.md',
    'docs/README.md', 'docs/ARCHITECTURE.md',
    'docs/archive/README_2_3_ORIGINAL.md', 'docs/archive/RECHECK_2_3.md',
    'ERROR_CODES.md', 'TEST_RESULTS.md', 'AI_WORKFLOW_RU.md', 'build_release.py',
    'SETUP_TELEGRAM.cmd', 'START_TELEGRAM.cmd', 'STOP_TELEGRAM.cmd', 'TELEGRAM_RU.md',
    'NEWS_CALENDAR_RU.md',
    'CONTINUOUS_ANALYSIS_RU.md', 'STRATEGY_BREAKOUT_REVIEW_RU.md',
    'AUDIT_FIXES_RU.md',
    'LABEL_AUDIT_RU.md',
    'UPDATE_STATISTICS.cmd', 'TRADE_STATISTICS_RU.md',
    'VALIDATION_PLAN_RU.md',
    'LEARNING_RU.md',
    'ARCHIVE_AUDIT_RU.md', 'VALIDATION_OPERATIONS_RU.md', 'setup_autostart.ps1',
    'SIGNAL_ANALYTICS_RU.md',
    'RUNTIME_DATA_QUALITY_RU.md',
)

# Personal journal snapshots are optional. A fresh source checkout is installable
# without copying anyone's financial history into the repository.
REPORT_FILES = (
    'reports/trades/trade_statistics.json', 'reports/trades/trade_statistics.md',
    'reports/trades/trade_statistics.csv', 'reports/trades/trade_statistics.sqlite3',
    'reports/trades/orders.json',
)


def build_release(root: Path, output: Path) -> Path:
    root = root.resolve()
    files = [root / name for name in ROOT_FILES]
    files += [root / name for name in REPORT_FILES if (root / name).is_file()]
    files += sorted((root / 'signaldesk').glob('*.py'))
    files += sorted((root / 'tests').glob('test_*.py'))
    files += sorted((root / 'samples').glob('*.csv'))
    snapshots = root / 'reports' / 'trades' / 'snapshots'
    files += sorted(path for path in snapshots.rglob('*.json')
                    if path.name in ('origin_occurrences.json', 'snapshot_report.json'))
    required = {'app.py', 'core.py', 'analysis.py', 'assistant_ui.py', 'credentials.py', 'errors.py', 'chart.py', 'live.py', 'live_store.py', 'market_ui.py', 'instance.py'}
    if not required <= {path.name for path in files if path.parent == root / 'signaldesk'}:
        raise ValueError('The application package is incomplete')
    payloads = {}
    for path in files:
        if path.is_symlink() or not path.is_file():
            raise ValueError(f'Required release file is missing or is a link: {path.name}')
        payloads[path.relative_to(root).as_posix()] = path.read_bytes()
    for name in ('INSTALL.cmd', 'install.ps1', 'START_WINDOWS.bat',
                 'SETUP_TELEGRAM.cmd', 'START_TELEGRAM.cmd', 'STOP_TELEGRAM.cmd',
                 'UPDATE_STATISTICS.cmd', 'setup_autostart.ps1'):
        content = payloads[name]
        content.decode('ascii')
        if b'\n' in content.replace(b'\r\n', b''):
            raise ValueError(f'{name} must retain CRLF newlines for Windows')
    manifest = ''.join(
        hashlib.sha256(content).hexdigest() + '  ' + name + '\n'
        for name, content in sorted(payloads.items())
    )
    payloads['MANIFEST.sha256'] = manifest.encode('ascii')
    payloads['BUILD_INFO.json'] = json.dumps({
        'version': __version__,
        'source_manifest_sha256': hashlib.sha256(manifest.encode('ascii')).hexdigest(),
        'built_at_utc': datetime.now(timezone.utc).isoformat(),
        'platform': 'Windows 10/11; Python 3.11+ with Tkinter',
        'format': 'source installer; INSTALL.cmd',
        'verification_record': 'See TEST_RESULTS.md; the build command does not run runtime checks.',
    }, ensure_ascii=False, indent=2).encode('utf-8')
    output = output.resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists():
        raise FileExistsError('Choose a new output path; existing releases are not overwritten')
    with zipfile.ZipFile(output, 'x', compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in sorted(payloads.items()):
            archive.writestr('SignalDesk_PC/' + name, content)
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path,
                        default=Path('release') / ('SignalDesk_PC_Windows_' + __version__.replace('.', '_') + '.zip'))
    args = parser.parse_args()
    result = build_release(Path(__file__).parent, args.output)
    print(result)
    print('SHA256:', hashlib.sha256(result.read_bytes()).hexdigest())


if __name__ == '__main__':
    main()
