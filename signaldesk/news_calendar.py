"""Public weekly economic schedule, with observation-time revision history.

Forex Factory's weekly export supplies a schedule, forecasts and previous values;
it does not supply actual releases. No trading database is opened or modified.
"""
from __future__ import annotations

from . import __version__
from datetime import datetime
from email.utils import parsedate_to_datetime
import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3
import time
import urllib.error
import urllib.request


FEED_URL = 'https://nfs.faireconomy.media/ff_calendar_thisweek.json'
SOURCE_URL = 'https://www.forexfactory.com/calendar'
SOURCE = 'forex_factory'
MIN_INTERVAL = 3600
STALE_AFTER = 7200
MAX_BYTES = 1_000_000
MAX_EVENTS = 2000


class CalendarError(ValueError):
    """A safe diagnostic code, without HTTP bodies or arbitrary server text."""


def _time(value):
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise CalendarError('CALENDAR_TIME_INVALID')
    return float(value)


def _text(value, maximum, *, required=False):
    if not isinstance(value, str) or len(value) > maximum:
        raise CalendarError('CALENDAR_FIELD_INVALID')
    value = ' '.join(value.split())
    if (required and not value) or any(ord(c) < 32 for c in value):
        raise CalendarError('CALENDAR_FIELD_INVALID')
    return value


def _normalize(row):
    if not isinstance(row, dict):
        raise CalendarError('CALENDAR_ROW_INVALID')
    title = _text(row.get('title'), 500, required=True)
    currency = _text(row.get('country'), 8, required=True).upper()
    if currency != 'ALL' and not re.fullmatch('[A-Z]{3}', currency):
        raise CalendarError('CALENDAR_CURRENCY_INVALID')
    impact = _text(row.get('impact'), 10, required=True).upper()
    if impact not in ('HIGH', 'MEDIUM', 'LOW', 'HOLIDAY'):
        raise CalendarError('CALENDAR_IMPACT_INVALID')
    stamp = _text(row.get('date'), 40, required=True)
    try:
        date = datetime.fromisoformat(stamp.replace('Z', '+00:00'))
        if date.tzinfo is None or date.utcoffset() is None or not 1970 <= date.year <= 2100:
            raise ValueError()
        scheduled = _time(date.timestamp())
    except (ValueError, OverflowError, OSError):
        raise CalendarError('CALENDAR_DATE_INVALID') from None
    # Keep the original day identity for existing records. Ingest disambiguates
    # multiple same-title occurrences by exact time; the export has no event ID.
    identity = json.dumps([currency, title.casefold(), date.date().isoformat()], ensure_ascii=False)
    key = SOURCE + ':' + hashlib.sha256(identity.encode('utf-8')).hexdigest()
    return dict(event_key=key, currency=currency, title=title, impact=impact,
                scheduled_ts=scheduled, publisher_date=date.date().isoformat(),
                forecast=_text(row.get('forecast', ''), 120),
                previous=_text(row.get('previous', ''), 120))


def decode_feed(body):
    if not isinstance(body, bytes) or len(body) > MAX_BYTES:
        raise CalendarError('CALENDAR_RESPONSE_TOO_LARGE')
    try:
        rows = json.loads(body.decode('utf-8-sig'))
    except (ValueError, UnicodeError):
        raise CalendarError('CALENDAR_JSON_INVALID') from None
    if not isinstance(rows, list) or not rows or len(rows) > MAX_EVENTS:
        raise CalendarError('CALENDAR_EVENT_COUNT_INVALID')
    return rows


class CalendarStore:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.path, timeout=5)
        self.db.row_factory = sqlite3.Row
        self.db.executescript('''
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS calendar_events(
                event_key TEXT PRIMARY KEY,first_seen_ts REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS calendar_observations(
                id INTEGER PRIMARY KEY,event_key TEXT NOT NULL,observed_at REAL NOT NULL,
                currency TEXT NOT NULL,title TEXT NOT NULL,impact TEXT NOT NULL,
                scheduled_ts REAL NOT NULL,publisher_date TEXT NOT NULL,
                forecast TEXT NOT NULL,previous TEXT NOT NULL,source_updated TEXT,
                active INTEGER NOT NULL DEFAULT 1,UNIQUE(event_key,observed_at));
            CREATE INDEX IF NOT EXISTS calendar_observation_time
                ON calendar_observations(event_key,observed_at,id);
            CREATE TABLE IF NOT EXISTS calendar_sync_state(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS calendar_sync_history(
                id INTEGER PRIMARY KEY,observed_at REAL NOT NULL,status TEXT NOT NULL,
                event_count INTEGER,error_code TEXT);
        ''')
        self.db.commit()

    def close(self):
        self.db.close()

    def _get(self, key, default=None):
        row = self.db.execute('SELECT value FROM calendar_sync_state WHERE key=?', (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def _set(self, key, value):
        self.db.execute('INSERT OR REPLACE INTO calendar_sync_state VALUES (?,?)',
                        (key, json.dumps(value, allow_nan=False)))

    def _success(self, now, count, status='OK'):
        self._set('last_success', now)
        self._set('failures', 0)
        self.db.execute('INSERT INTO calendar_sync_history(observed_at,status,event_count) VALUES (?,?,?)',
                        (now, status, count))

    def _snapshot_events(self, rows, now):
        groups = {}
        for row in rows:
            event = _normalize(row)
            timed = groups.setdefault(event['event_key'], {})
            previous = timed.get(event['scheduled_ts'])
            if previous is not None and previous != event:
                # The same occurrence has contradictory values. There is no
                # publisher ID or revision order with which to choose a winner.
                raise CalendarError('CALENDAR_DUPLICATE_CONFLICT')
            timed[event['scheduled_ts']] = event
        normalized = {}
        for base, occurrences in groups.items():
            previous = self.db.execute('''SELECT o.event_key,o.scheduled_ts FROM calendar_observations o
                WHERE (o.event_key=? OR o.event_key GLOB ?) AND o.observed_at<=?
                AND o.id=(SELECT p.id FROM calendar_observations p WHERE p.event_key=o.event_key
                    AND p.observed_at<=? ORDER BY p.observed_at DESC,p.id DESC LIMIT 1)''',
                (base,base+':at:*',now,now)).fetchall()
            existing = {record['event_key']:record['scheduled_ts'] for record in previous}
            for event in occurrences.values():
                stamp = event['scheduled_ts']
                timed_key = base+':at:'+hashlib.sha256(json.dumps(stamp).encode('ascii')).hexdigest()
                if existing.get(base) == stamp:
                    key = base  # Preserve an already observed legacy occurrence.
                elif existing.get(timed_key) == stamp:
                    key = timed_key  # Stable even if another occurrence disappears.
                elif len(occurrences)==1 and not (set(existing)-{base}):
                    key = base  # Preserve the existing single-occurrence revision API.
                else:
                    # Several occurrences cannot share the day-only identity.
                    # A newly distinguished occurrence is first seen NOW; it
                    # never inherits the earlier occurrence's first_seen_ts.
                    key = timed_key
                normalized[key] = dict(event,event_key=key)
        return normalized

    def ingest(self, rows, received_at, source_updated=None):
        now = _time(received_at)
        if not isinstance(rows, list) or not rows or len(rows) > MAX_EVENTS:
            raise CalendarError('CALENDAR_EVENT_COUNT_INVALID')
        normalized = self._snapshot_events(rows,now)
        updated = str(source_updated)[:120] if source_updated is not None else None
        added = revisions = 0
        with self.db:
            for event in normalized.values():
                key = event['event_key']
                old = self.db.execute('SELECT * FROM calendar_observations WHERE event_key=? ORDER BY observed_at DESC,id DESC LIMIT 1',
                                      (key,)).fetchone()
                inserted = self.db.execute('INSERT OR IGNORE INTO calendar_events VALUES (?,?)', (key, now)).rowcount
                added += inserted
                # Preserve the earliest genuinely observed timestamp for historical imports.
                self.db.execute('UPDATE calendar_events SET first_seen_ts=MIN(first_seen_ts,?) WHERE event_key=?', (now,key))
                changed = old and any(old[k] != event[k] for k in ('currency','title','impact','scheduled_ts','forecast','previous'))
                if changed and old['observed_at']==now:
                    raise CalendarError('CALENDAR_OBSERVATION_CONFLICT')
                revisions += bool(changed)
                self.db.execute('''INSERT OR IGNORE INTO calendar_observations
                    (event_key,observed_at,currency,title,impact,scheduled_ts,publisher_date,forecast,previous,source_updated)
                    VALUES (?,?,?,?,?,?,?,?,?,?)''', (key,now,event['currency'],event['title'],event['impact'],
                        event['scheduled_ts'],event['publisher_date'],event['forecast'],event['previous'],updated))
            # Disappearing future events on a date covered by this snapshot are withdrawn.
            # Past events remain available for reaction analysis and weekly rollover.
            dates = {event['publisher_date'] for event in normalized.values()}
            current = self.events(as_of=now, start=now, end=now+8*86400)
            for old in current:
                if old['event_key'] in normalized:
                    continue
                record = self.db.execute('SELECT * FROM calendar_observations WHERE event_key=? AND observed_at<=? ORDER BY observed_at DESC,id DESC LIMIT 1',
                                         (old['event_key'],now)).fetchone()
                if min(dates)<=record['publisher_date']<=max(dates):
                    self.db.execute('''INSERT OR IGNORE INTO calendar_observations
                        (event_key,observed_at,currency,title,impact,scheduled_ts,publisher_date,forecast,previous,source_updated,active)
                        VALUES (?,?,?,?,?,?,?,?,?,?,0)''', (record['event_key'],now,record['currency'],record['title'],record['impact'],
                            record['scheduled_ts'],record['publisher_date'],record['forecast'],record['previous'],updated))
            self._success(now,len(normalized))
        return {'events':len(normalized),'added':added,'revisions':revisions}

    def events(self, as_of, start, end):
        as_of, start, end = _time(as_of), _time(start), _time(end)
        if end < start:
            raise CalendarError('CALENDAR_WINDOW_INVALID')
        rows = self.db.execute('''SELECT o.*,e.first_seen_ts FROM calendar_observations o
            JOIN calendar_events e ON e.event_key=o.event_key
            WHERE o.observed_at<=? AND o.id=(SELECT p.id FROM calendar_observations p
                WHERE p.event_key=o.event_key AND p.observed_at<=? ORDER BY p.observed_at DESC,p.id DESC LIMIT 1)
                AND o.active=1 AND o.scheduled_ts BETWEEN ? AND ? ORDER BY o.scheduled_ts,o.event_key''',
            (as_of,as_of,start,end)).fetchall()
        result=[]
        semantic=('currency','title','impact','scheduled_ts','forecast','previous','active')
        for r in rows:
            revision_first_seen=r['observed_at']
            current=tuple(r[key] for key in semantic)
            history=self.db.execute('SELECT * FROM calendar_observations WHERE event_key=? AND observed_at<=? ORDER BY observed_at DESC,id DESC',
                                    (r['event_key'],as_of)).fetchall()
            for previous in history:
                if tuple(previous[key] for key in semantic)!=current:
                    break
                revision_first_seen=previous['observed_at']
            result.append(dict(event_key=r['event_key'],currency=r['currency'],title=r['title'],impact=r['impact'],
            scheduled_ts=r['scheduled_ts'],first_seen_ts=r['first_seen_ts'],last_seen_ts=r['observed_at'],
            revision_first_seen_ts=revision_first_seen,
            forecast=r['forecast'],previous=r['previous'],actual=None,source=SOURCE,source_url=SOURCE_URL,
            seen_before_event=revision_first_seen<=r['scheduled_ts'],time_precision='scheduled_unverified'))
        return result

    def health(self, as_of):
        now = _time(as_of)
        last = self.db.execute('SELECT * FROM calendar_sync_history WHERE observed_at<=? ORDER BY observed_at DESC,id DESC LIMIT 1', (now,)).fetchone()
        good = self.db.execute("SELECT observed_at,event_count FROM calendar_sync_history WHERE observed_at<=? AND status IN ('OK','NOT_MODIFIED') ORDER BY observed_at DESC,id DESC LIMIT 1", (now,)).fetchone()
        age = now-good[0] if good else None
        status = ('unavailable' if not good else 'stale' if age>STALE_AFTER or last['status']=='ERROR' else 'ok')
        return dict(status=status,source=SOURCE,source_url=SOURCE_URL,last_success=good[0] if good else None,
            age_seconds=age,event_count=good[1] if good else 0,
            last_error=last['error_code'] if last and last['status']=='ERROR' else None,
            actual_available=False,update_interval_seconds=MIN_INTERVAL)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class CalendarSync:
    def __init__(self, store, opener=None, clock=None):
        self.store = store
        self.opener = opener if opener is not None else urllib.request.build_opener(_NoRedirect())
        self.clock = clock if clock is not None else time.time

    def seed(self, body, received_at, etag=None, last_modified=None):
        rows = decode_feed(body)
        result = self.store.ingest(rows,received_at,last_modified)
        with self.store.db:
            self.store._set('etag',_header(etag))
            self.store._set('last_modified',_header(last_modified))
            self.store._set('next_fetch_at',_time(received_at)+MIN_INTERVAL)
        return dict(result,status='seeded',requested=False)

    def sync(self, now):
        now = _time(now)
        store = self.store
        # Reserve before network I/O: interruption cannot cause a request loop.
        store.db.execute('BEGIN IMMEDIATE')
        try:
            next_fetch = store._get('next_fetch_at',0)
            if now < next_fetch:
                store.db.commit()
                return dict(status='cached',requested=False,next_fetch_at=next_fetch)
            store._set('last_attempt',now)
            store._set('next_fetch_at',now+MIN_INTERVAL)
            store.db.commit()
        except Exception:
            store.db.rollback()
            raise
        headers = {'User-Agent':f'SignalDesk/{__version__} personal-calendar-client','Accept':'application/json'}
        for key, name in (('etag','If-None-Match'),('last_modified','If-Modified-Since')):
            value = _header(store._get(key))
            if value:
                headers[name] = value
        request = urllib.request.Request(FEED_URL,headers=headers,method='GET')
        retry_after = None
        try:
            try:
                response = (self.opener.open if hasattr(self.opener,'open') else self.opener)(request,timeout=10)
            except urllib.error.HTTPError as error:
                if error.code == 304:
                    received=max(now,_time(self.clock()))
                    if store._get('last_success') is None:
                        raise CalendarError('CALENDAR_EMPTY_304') from None
                    count = store.health(received)['event_count']
                    with store.db:
                        store._success(received,count,'NOT_MODIFIED')
                        store._set('next_fetch_at',received+MIN_INTERVAL)
                    return dict(status='not_modified',requested=True,events=count,received_at=received)
                retry_after = _retry_after(error.headers.get('Retry-After') if error.headers else None,now)
                raise CalendarError('CALENDAR_HTTP_'+str(error.code)) from None
            with response:
                if getattr(response,'status',200)!=200:
                    raise CalendarError('CALENDAR_HTTP_STATUS_INVALID')
                if hasattr(response,'geturl') and response.geturl()!=FEED_URL:
                    raise CalendarError('CALENDAR_REDIRECT_REJECTED')
                body = response.read(MAX_BYTES+1)
                received=max(now,_time(self.clock()))
                rows = decode_feed(body)
                result = store.ingest(rows,received,response.headers.get('Last-Modified'))
                with store.db:
                    store._set('etag',_header(response.headers.get('ETag')))
                    store._set('last_modified',_header(response.headers.get('Last-Modified')))
                    store._set('next_fetch_at',received+MIN_INTERVAL)
            return dict(result,status='updated',requested=True,received_at=received)
        except (CalendarError,OSError,urllib.error.URLError) as error:
            code = str(error) if isinstance(error,CalendarError) else 'CALENDAR_NETWORK_ERROR'
            failures = store._get('failures',0)+1
            delay = min(6*MIN_INTERVAL,MIN_INTERVAL*2**min(failures-1,3))
            next_fetch = max(now+delay,retry_after or 0)
            with store.db:
                store._set('failures',failures)
                store._set('next_fetch_at',next_fetch)
                store.db.execute('INSERT INTO calendar_sync_history(observed_at,status,error_code) VALUES (?,\'ERROR\',?)', (now,code))
            return dict(status='error',requested=True,error=code,next_fetch_at=next_fetch)


def _header(value):
    return value if isinstance(value,str) and 0<len(value)<=200 and '\r' not in value and '\n' not in value else None


def _retry_after(value, now):
    if not isinstance(value,str):
        return None
    try:
        result = now+float(value) if re.fullmatch(r'\d+(?:\.\d+)?',value) else parsedate_to_datetime(value).timestamp()
        return max(now+MIN_INTERVAL,min(now+86400,result)) if math.isfinite(result) else None
    except (ValueError,OverflowError,TypeError):
        return None
