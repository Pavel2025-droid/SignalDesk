"""Bounded economic-calendar refresh and read-only market reaction reports."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
import time

from .instance import InstanceLock
from .data_paths import data_folder
from .telegram_notify import resolve_source


def atomic_write(path, text):
    path = Path(path)
    temporary = path.with_suffix(path.suffix+'.tmp')
    temporary.write_text(text, encoding='utf-8')
    temporary.replace(path)


def write_reports(store, source, folder, now):
    from .news_analytics import build_report, render_report
    source = Path(source).resolve()
    report = build_report(source, store, now=now)
    report['source_path'] = str(source)
    packed = json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False)
    rendered = render_report(report)
    for target in (Path(folder), source.parent):
        atomic_write(target/'news_analytics.json', packed)
        atomic_write(target/'news_analytics.md', rendered)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description='Календарь и реакция цены для аналитики SignalDesk.')
    parser.add_argument('--source', type=Path, help='Папка с analysis.sqlite3 или сам файл.')
    parser.add_argument('--folder', type=Path, default=data_folder()/'calendar')
    parser.add_argument('--deadline', type=float, default=None)
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--seed-initial', action='store_true', help='Использовать уже скачанную недельную выгрузку.')
    parser.add_argument('--stop', action='store_true')
    args = parser.parse_args(argv)
    folder = args.folder.resolve()
    folder.mkdir(parents=True, exist_ok=True)
    stop = folder/'stop.request'
    if args.stop:
        stop.write_text('stop\n', encoding='ascii')
        return 0
    now = time.time()
    deadline = now+8*3600 if args.deadline is None else args.deadline
    if not math.isfinite(deadline) or not now<deadline<=now+12*3600:
        parser.error('Дедлайн должен быть в пределах следующих 12 часов.')
    lock = InstanceLock(folder/'calendar.lock')
    if not lock.acquire():
        print('Обновление календаря уже запущено.')
        return 1
    store = None
    try:
        from .news_calendar import CalendarStore, CalendarSync
        store = CalendarStore(folder/'calendar.sqlite3')
        sync = CalendarSync(store)
        stop.unlink(missing_ok=True)
        if args.seed_initial and not store.db.execute('SELECT 1 FROM calendar_observations LIMIT 1').fetchone():
            metadata = json.loads((folder/'initial_download_meta.json').read_text(encoding='utf-8'))
            sync.seed((folder/'initial_download.json').read_bytes(), metadata['received'],
                      etag=metadata.get('etag'), last_modified=metadata.get('last_modified'))
        print('Календарь Forex Factory: обновление по часу; аналитический отчёт — каждую минуту.')
        while not stop.exists() and time.time()<deadline:
            cycle = time.time()
            error_type = None
            try:
                sync.sync(cycle)
            except Exception as error:
                error_type = type(error).__name__
            try:
                source = resolve_source(args.source)
                report = write_reports(store, source, folder, time.time())
                event_count = len(report.get('events', []))
            except (OSError, ValueError, TypeError, KeyError, sqlite3.Error) as error:
                error_type = type(error).__name__
                event_count = None
            health = store.health(time.time())
            status = dict(at_utc=datetime.now(timezone.utc).isoformat(),
                          state='collecting' if error_type is None and health['status']=='ok' else 'degraded',
                          health=health, event_count=event_count,
                          error_type=error_type, deadline_utc=deadline)
            atomic_write(folder/'status.json', json.dumps(status, ensure_ascii=False, indent=2))
            if args.once:
                break
            until = min(deadline, cycle+60)
            while not stop.exists() and time.time()<until:
                time.sleep(max(0, min(1, until-time.time())))
        return 0
    finally:
        if store is not None:
            store.close()
        lock.close()


if __name__ == '__main__':
    raise SystemExit(main())
