"""Read-only, one-minute SignalDesk predictions -> a paired Telegram chat.

No broker connection, trading commands, or imports of the trading engine.
Delivery intents live in a separate database. An ambiguous HTTP result is never
resent automatically: Telegram sendMessage has no idempotency key.
"""
from __future__ import annotations

import argparse
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import time
import urllib.error
import urllib.request

from .instance import InstanceLock

MOSCOW = timezone(timedelta(hours=3))
MODEL = 'sma3_10_frozen'
MAX_AGE = 5.0
MAX_MESSAGE = 3500
MAX_RESPONSE = 1_000_000
SOURCE_POLL_SECONDS = 5.0
_SOURCE_POLL = ContextVar('telegram_source_poll', default=None)
METHODS = frozenset(('getMe', 'getWebhookInfo', 'getUpdates', 'sendMessage'))
CURRENCIES = frozenset(('USD', 'EUR', 'GBP', 'JPY', 'CHF', 'CAD', 'AUD', 'NZD',
    'CNH', 'CNY', 'HKD', 'SGD', 'NOK', 'SEK', 'DKK', 'PLN', 'CZK', 'HUF',
    'TRY', 'ZAR', 'MXN', 'BRL', 'RUB', 'INR', 'PKR', 'EGP', 'DZD', 'BDT',
    'IDR', 'MYR', 'THB', 'VND', 'PHP', 'KRW', 'ARS', 'CLP', 'COP', 'AED',
    'SAR', 'QAR', 'ILS', 'UAH', 'NGN', 'KES', 'TWD', 'MAD', 'TND', 'JOD'))


class TelegramError(RuntimeError):
    def __init__(self, code, retry_after=None, uncertain=False):
        # Never include an HTTP exception, request URL, token, or response text.
        super().__init__(code)
        self.code = code
        self.retry_after = retry_after
        self.uncertain = uncertain


class _SourcePollCancelled(RuntimeError):
    """Local cancellation, deliberately outside validators' SQLite fallback."""


class _SourcePollBudget:
    def __init__(self, seconds, stop, monotonic):
        self.monotonic, self.stop = monotonic, Path(stop)
        self.started = monotonic()
        self.deadline = self.started + seconds
        self.next_stop_check = self.started
        self.reason = None
        self.acknowledging = False
        self.acknowledged_messages = 0

    def cancelled(self, *, force=False):
        # An HTTP request already made must finish its existing ledger/receipt
        # bookkeeping. Cancellation resumes before the next heavy stage/send.
        if self.acknowledging:
            return False
        now = self.monotonic()
        if self.reason is None and (force or now >= self.next_stop_check):
            self.next_stop_check = now + .05
            if self.stop.exists():
                self.reason = 'SOURCE_POLL_STOP_REQUESTED'
        if self.reason is None and now >= self.deadline:
            self.reason = 'SOURCE_POLL_BUDGET_EXCEEDED'
        return self.reason is not None

    def check(self, *, resume=False):
        if resume:
            self.acknowledging = False
        if self.cancelled(force=True):
            raise _SourcePollCancelled(self.reason)


class _PollSourceCursor(sqlite3.Cursor):
    def _checked(self, method, *args, **kwargs):
        budget = self.connection._poll_budget
        if budget is not None:
            budget.check()
        try:
            result = getattr(super(), method)(*args, **kwargs)
        except sqlite3.Error:
            if budget is not None:
                budget.check()  # Never turn an interrupted query into partial diagnostics.
            raise
        if budget is not None:
            budget.check()
        return result

    def execute(self, *args, **kwargs):
        return self._checked('execute', *args, **kwargs)

    def fetchone(self):
        return self._checked('fetchone')

    def fetchall(self):
        return self._checked('fetchall')

    def fetchmany(self, *args, **kwargs):
        return self._checked('fetchmany', *args, **kwargs)

    def __next__(self):
        return self._checked('__next__')


class _PollSourceConnection(sqlite3.Connection):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._poll_budget = _SOURCE_POLL.get()
        if self._poll_budget is not None:
            self.set_progress_handler(lambda: int(self._poll_budget.cancelled()), 1000)

    def cursor(self, factory=_PollSourceCursor):
        return super().cursor(factory)

    def execute(self, *args, **kwargs):
        return self.cursor().execute(*args, **kwargs)


class _PollClientGuard:
    """Only a pre-request cancellation gate; HTTP/ack semantics stay delegated."""
    def __init__(self, client, budget):
        self.client, self.budget = client, budget

    def call(self, method, payload=None):
        # A cached dispatcher/client reference must use the current poll's
        # context, not a budget retained from an earlier completed pass.
        budget = _SOURCE_POLL.get() or self.budget
        budget.check(resume=True)
        try:
            result = self.client.call(method, payload)
            if method == 'sendMessage' and isinstance(result, dict) and type(result.get('message_id')) is int:
                budget.acknowledged_messages += 1
            return result
        finally:
            budget.acknowledging = True


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise TelegramError('TELEGRAM_REDIRECT_REJECTED', uncertain=True)


class TelegramClient:
    def __init__(self, token, timeout=3, opener=None):
        if not isinstance(token, str) or not re.fullmatch(r'[0-9]{5,20}:[A-Za-z0-9_-]{20,200}', token):
            raise TelegramError('TELEGRAM_TOKEN_INVALID')
        self._token = token
        self.timeout = timeout
        self._opener = opener or urllib.request.build_opener(
            urllib.request.ProxyHandler({}), _NoRedirect())

    def call(self, method, payload=None):
        if method not in METHODS:
            raise TelegramError('TELEGRAM_METHOD_REJECTED')
        data = json.dumps(payload or {}, ensure_ascii=False).encode('utf-8')
        request = urllib.request.Request(
            'https://api.telegram.org/bot' + self._token + '/' + method,
            data=data, headers={'Content-Type': 'application/json'}, method='POST')
        try:
            with self._opener.open(request, timeout=self.timeout) as response:
                raw = response.read(MAX_RESPONSE + 1)
        except urllib.error.HTTPError as error:
            try:
                raw = error.read(MAX_RESPONSE + 1)
            except Exception:
                raw = b''
            finally:
                error.close()
            retry = None
            try:
                body = json.loads(raw)
                value = body.get('parameters', {}).get('retry_after')
                if type(value) is int and 0 < value <= 86400:
                    retry = value
            except (ValueError, TypeError, AttributeError):
                pass
            raise TelegramError('TELEGRAM_HTTP_' + str(error.code), retry,
                                uncertain=error.code >= 500) from None
        except TelegramError:
            raise
        except Exception:
            raise TelegramError('TELEGRAM_TRANSPORT_ERROR', uncertain=True) from None
        try:
            if len(raw) > MAX_RESPONSE:
                raise ValueError()
            body = json.loads(raw)
            if not isinstance(body, dict) or body.get('ok') is not True:
                raise ValueError()
            return body['result']
        except (ValueError, KeyError, TypeError):
            raise TelegramError('TELEGRAM_RESPONSE_INVALID', uncertain=True) from None


def data_folder():
    if os.name == 'nt':
        return Path(os.environ.get('LOCALAPPDATA', Path.home() / 'AppData' / 'Local')) / 'SignalDesk2_3'
    return Path(os.environ.get('XDG_DATA_HOME', Path.home() / '.local' / 'share')) / 'SignalDesk2_3'


def resolve_source(folder=None):
    if folder is not None:
        candidate = Path(folder).expanduser().resolve()
        return candidate if candidate.name == 'analysis.sqlite3' else candidate / 'analysis.sqlite3'
    candidates = []
    for name in ('active_analysis_session.json', 'active_demo_session.json'):
        pointer = data_folder() / name
        try:
            value = json.loads(pointer.read_text(encoding='utf-8-sig'))
            candidate = Path(value['folder']).resolve() / 'analysis.sqlite3'
            if candidate.is_file():
                candidates.append((pointer.stat().st_mtime_ns, candidate))
        except (OSError, ValueError, KeyError, TypeError):
            continue
    if candidates:
        return max(candidates, key=lambda item: item[0])[1]
    raise ValueError('Не найдена активная сессия анализа. Укажите --folder.')


def open_source(path):
    path = Path(path).resolve()
    db = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=2, factory=_PollSourceConnection)
    try:
        db.execute('PRAGMA query_only=ON')
        required = {
            'predictions': {'id', 'asset', 'model', 'created', 'due', 'entry_ts', 'entry', 'direction', 'status'},
            'quotes': {'asset', 'ts', 'kind', 'received'},
            'bars': {'asset', 'minute'},
        }
        for table, columns in required.items():
            actual = {row[1] for row in db.execute('PRAGMA table_info(' + table + ')')}
            if not columns <= actual:
                raise ValueError('Нужна analysis.sqlite3 с прогнозами ночного анализатора.')
        return db
    except BaseException:
        db.close()
        raise


def _number(value):
    return type(value) in (int, float) and math.isfinite(value)


def asset_label(asset):
    from .signal_selection import is_currency_pair
    suffix = ' OTC' if asset.lower().endswith('_otc') else ''
    symbol = asset[:-4] if suffix else asset
    if is_currency_pair(asset):
        return symbol[:3].upper() + '/' + symbol[3:].upper() + suffix
    return symbol + suffix


@dataclass(frozen=True)
class Signal:
    id: int
    asset: str
    created: float
    due: float
    entry_ts: float
    entry: float
    direction: str


def read_signals(db, after_id, now, allowed_assets=None, defer_unready=True):
    """Return the scan cursor and only usable, still-fresh predictions."""
    rows = db.execute('''SELECT id,asset,model,created,due,entry_ts,entry,direction,status
        FROM predictions WHERE id>? ORDER BY id LIMIT 1000''', (after_id,)).fetchall()
    result = []
    high = after_id
    for pid, asset, model, created, due, entry_ts, entry, direction, status in rows:
        if allowed_assets is not None and asset not in allowed_assets:
            high = pid
            continue
        if (type(pid) is not int or model != MODEL or status != 'PENDING'
                or direction not in ('call', 'put') or not isinstance(asset, str)
                or not re.fullmatch(r'[A-Za-z0-9_./#-]{1,64}', asset)
                or not all(_number(n) for n in (created, due, entry_ts, entry))
                or entry <= 0 or not 0 <= now - created <= MAX_AGE
                or abs(due - created - 60) > 0.001
                or not 0 <= created - entry_ts <= 5):
            high = pid
            continue
        if not fresh_market(db, asset, created, entry_ts, now):
            # Predictions can commit before their buffered entry quotes. Keep
            # a contiguous cursor so this row is retried without replaying any
            # accepted rows or delivering later IDs ahead of it.
            if defer_unready:
                break
            high = pid
            continue
        result.append(Signal(pid, asset, created, due, entry_ts, entry, direction))
        high = pid
    return high, result


def fresh_market(db, asset, created, entry_ts, now):
    # The same stream quote used for the prediction must exist. Recent history
    # alone must not make a disconnected asset look current.
    entry = db.execute("SELECT 1 FROM quotes WHERE asset=? AND ts=? AND kind='stream'",
                       (asset, entry_ts)).fetchone()
    recent = db.execute("SELECT ts,received FROM quotes WHERE asset=? AND kind='stream' ORDER BY ts DESC LIMIT 1",
                        (asset,)).fetchone()
    previous_minute = int(created // 60) * 60 - 60
    bars = db.execute('SELECT minute FROM bars WHERE asset=? AND minute<=? ORDER BY minute DESC LIMIT 10',
                      (asset, previous_minute)).fetchall()
    return bool(entry and recent
                and all(_number(n) and 0 <= now - n <= 5 for n in recent)
                and [r[0] for r in bars] == [previous_minute - i * 60 for i in range(10)])


def _line(signal, include_native=True):
    arrow = '🟢 ↑ ВВЕРХ' if signal.direction == 'call' else '🔴 ↓ ВНИЗ'
    start = datetime.fromtimestamp(signal.created, MOSCOW).strftime('%H:%M:%S')
    end = datetime.fromtimestamp(signal.due, MOSCOW).strftime('%H:%M:%S')
    label = (f'{asset_label(signal.asset)} ({signal.asset}) · ' if include_native
             else asset_label(signal.asset) + ' ')
    return f'{label}{arrow} · {start}–{end} МСК'


def message_batches(signals, now):
    """Batch all assets without an out-of-date, one-message-per-asset queue."""
    header = 'SignalDesk · DEMO\nПрогноз на 1 минуту от формирования\n'
    footer = '\nМСК = UTC+3. Исследовательский прогноз, возможны ошибки.'
    batch = []
    length = len(header) + len(footer)
    for signal in signals:
        line = _line(signal)
        if batch and length + len(line) + 1 > MAX_MESSAGE:
            yield batch, header + '\n'.join(_line(s) for s in batch) + footer
            batch, length = [], len(header) + len(footer)
        batch.append(signal)
        length += len(line) + 1
    if batch:
        yield batch, header + '\n'.join(_line(s) for s in batch) + footer


def selected_message(signals, metrics, spikes=None):
    blocks = []
    for signal in signals:
        item = metrics[signal.asset]
        history = (f"история {item['hit_rate']:.1%} ({item['wins']}/{item['n']})"
                   if _number(item.get('hit_rate')) and item.get('n',0)>0 else 'история —')
        block = (_line(signal, include_native=False) + '\n' +
            f"Выплата {item['current_payout']:g}% ·" +
            (f" завершение {item.get('completion_index', item.get('completion_issued', 0)+1)}/{item['completion_limit']}"
             if item.get('phase') == 'finishing' and 'completion_limit' in item else
             f" завершение до {datetime.fromtimestamp(item['finish_until'], MOSCOW).strftime('%H:%M:%S')}"
             if item.get('phase') == 'finishing' else '') + '\n' +
            history)
        spike = (spikes or {}).get(signal.asset)
        if spike:
            direction = {'up': '↑', 'down': '↓', 'mixed': '↕'}[spike['direction']]
            candle = 'Текущая' if spike.get('forming') else 'Предыдущая'
            block += f"\n{spike['marker']} {candle} свеча {direction} · размах {spike['range']:.3f}"
            ratios = [spike.get(key) for key in ('body_ratio','range_ratio') if _number(spike.get(key))]
            if ratios and spike.get('threshold_type') in ('relative','both'):
                block += f' · {max(ratios):.1f}× обычного'
        blocks.append(block)
    return '\n\n'.join(blocks)


def notice_text(notice, now=None):
    """Telegram text uses coloured status emoji; existing saved notices work too."""
    payload = notice.payload
    asset = payload.get('asset')
    if isinstance(asset, str) and asset:
        label = asset_label(asset)
        payout = payload.get('current_payout', payload.get('payout'))
        payout_text = f'{payout:g}%' if _number(payout) else 'уточняется'
        if notice.kind == 'finishing':
            if 'completion_limit' in payload:
                remaining = payload.get('completion_remaining', payload['completion_limit'])
                return (f'🔵 СНИЖЕНИЕ ВЫПЛАТЫ\n{label} · {payout_text}'
                        f'\nЕщё {remaining} поминутных сигналов, затем 🟡 закрытие')
            until = payload.get('finish_until')
            when = datetime.fromtimestamp(until, MOSCOW).strftime('%H:%M:%S') if _number(until) else 'уточняется'
            return (f'🔵 СНИЖЕНИЕ ВЫПЛАТЫ\n{label} · {payout_text}'
                    f'\nЗавершение серии до {when} МСК')
        if notice.kind == 'closed':
            return f'🟡 СЕРИЯ СИГНАЛОВ ЗАКРЫТА\n{label}'
        if notice.kind == 'planned' and all(key in payload for key in ('wins', 'n', 'hit_rate')):
            direction = {'call': '🟢 ↑', 'put': '🔴 ↓'}.get(payload.get('direction'), '⚪ нет оценки')
            observed = payload.get('direction_at')
            asof = (' (оценка ' + datetime.fromtimestamp(observed, MOSCOW).strftime('%H:%M') + ')'
                    if _number(observed) else '')
            earliest = payload.get('earliest_activation_at', payload.get('activation_at'))
            bounds = [v for v in (earliest, payload.get('not_before'), payload.get('finish_until')) if _number(v)]
            immediate = payload.get('immediate', False)
            if _number(now) and not immediate:
                bounds.append(math.ceil((now + 300)/60)*60)
            when = datetime.fromtimestamp(max(bounds), MOSCOW).strftime('%H:%M') if bounds else 'уточняется'
            return (f'🔵 ПЕРЕХОД НА ВАЛЮТНУЮ ПАРУ\nПлан серии: {label}, выплата {payout_text} · {direction}{asof}'
                    f"\nИстория {payload['wins']}/{payload['n']} ({payload['hit_rate']:.1%})"
                    + ('\nДобавлена сейчас' if immediate else f'\nНачало не раньше {when} МСК, через ≥5 мин'))
        if notice.kind == 'stopped':
            lowered = payload.get('reason') in ('payout_decreased', 'payout_below_minimum')
            heading = '🔵 СНИЖЕНИЕ ВЫПЛАТЫ' if lowered else '🔵 ОБНОВЛЕНИЕ СЕРИИ'
            return f'{heading}\n{label} · выплата {payout_text}\nСерия сигналов остановлена'
    if notice.kind == 'closed':
        heading = '🟡 СЕРИЯ СИГНАЛОВ ЗАКРЫТА'
    elif notice.kind in ('finishing', 'stopped') and notice.payload.get('reason') in ('payout_decreased', 'payout_below_minimum'):
        heading = '🔵 СНИЖЕНИЕ ВЫПЛАТЫ'
    elif notice.kind == 'planned':
        heading = '🔵 ПЕРЕХОД НА ВАЛЮТНУЮ ПАРУ'
    else:
        heading = '🔵 ОБНОВЛЕНИЕ СЕРИИ'
    return heading + '\n\n' + notice.text


class DeliveryStore:
    def __init__(self, folder, source):
        self.folder = Path(folder).resolve()
        source = Path(source).resolve()
        if self.folder == source.parent or source.is_relative_to(self.folder):
            raise ValueError('Журнал Telegram должен быть отдельно от исходной базы.')
        self.folder.mkdir(parents=True, exist_ok=True)
        ledger = self.folder / 'delivery.sqlite3'
        if ledger.is_symlink() or (ledger.exists() and
                (ledger.stat().st_nlink > 1 or (source.exists() and ledger.samefile(source)))):
            raise ValueError('Журнал Telegram не должен быть ссылкой на другую базу.')
        self.db = sqlite3.connect(ledger, timeout=2)
        # The independent delivery auditor holds a read snapshot while checking
        # source quotes. Its reads must not block durable notification intents.
        if self.db.execute('PRAGMA journal_mode=WAL').fetchone()[0].lower()!='wal':
            self.db.close()
            raise ValueError('The delivery ledger requires WAL for concurrent analytics')
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS cursors(source TEXT PRIMARY KEY,last_id INTEGER NOT NULL,fingerprint TEXT);
            CREATE TABLE IF NOT EXISTS deliveries(batch TEXT PRIMARY KEY,source TEXT,ids TEXT,
                created REAL,status TEXT,message_id INTEGER,code TEXT);
            CREATE TABLE IF NOT EXISTS delivery_timings(batch TEXT PRIMARY KEY,
                request_at REAL,acknowledged_at REAL,http_seconds REAL,status TEXT);
            UPDATE deliveries SET status='UNKNOWN',code='INTERRUPTED_SEND' WHERE status='SENDING';
            CREATE TABLE IF NOT EXISTS notice_dispatch(id TEXT PRIMARY KEY,status TEXT,
                claimed REAL,sent_at REAL,retry_at REAL,message_id INTEGER,code TEXT);
            UPDATE notice_dispatch SET status='UNKNOWN',code='INTERRUPTED_SEND' WHERE status='SENDING';
            CREATE TABLE IF NOT EXISTS forecast_minutes(minute INTEGER PRIMARY KEY,batch TEXT NOT NULL,
                claimed REAL NOT NULL);
            INSERT OR IGNORE INTO forecast_minutes(minute,batch,claimed)
                SELECT CAST(d.created/60 AS INTEGER)+1,'legacy-next:' || d.rowid,d.created FROM deliveries d
                WHERE d.status IN ('SENT','UNKNOWN','SENDING','REJECTED') AND d.created>=0
                    AND NOT EXISTS (SELECT 1 FROM forecast_minutes m WHERE m.batch=d.batch);
            INSERT OR IGNORE INTO forecast_minutes(minute,batch,claimed)
                SELECT CAST(created/60 AS INTEGER),batch,created FROM deliveries
                WHERE status IN ('SENT','UNKNOWN','SENDING','REJECTED') AND created>=0;
        ''')
        self.db.commit()

    def cursor(self, source, source_db):
        row = self.db.execute('SELECT last_id,fingerprint FROM cursors WHERE source=?', (source,)).fetchone()
        first = source_db.execute('''SELECT id,asset,model,created,due,entry_ts,entry,direction
            FROM predictions ORDER BY id LIMIT 1''').fetchone()
        fingerprint = hashlib.sha256(json.dumps(first).encode('utf-8')).hexdigest() if first else None
        last = source_db.execute('SELECT COALESCE(MAX(id),0) FROM predictions').fetchone()[0]
        if row:
            if last < row[0] or (row[1] is not None and row[1] != fingerprint):
                raise ValueError('База по этому пути заменена. Начните анализ в новой папке сессии.')
            if row[1] is None and fingerprint is not None:
                with self.db:
                    self.db.execute('UPDATE cursors SET fingerprint=? WHERE source=?', (fingerprint, source))
            return row[0]
        # First attachment starts after existing rows, never replays old history.
        with self.db:
            self.db.execute('INSERT INTO cursors VALUES (?,?,?)', (source, last, fingerprint))
        return last

    def claim(self, source, cursor, batches, now):
        claims = []
        with self.db:
            self.db.execute('UPDATE cursors SET last_id=MAX(last_id,?) WHERE source=?', (cursor, source))
            for signals, _ in batches:
                ids = json.dumps([s.id for s in signals], separators=(',', ':'))
                key = hashlib.sha256((source + ':' + ids).encode()).hexdigest()
                row = self.db.execute('INSERT OR IGNORE INTO deliveries VALUES (?,?,?,?,?,NULL,NULL)',
                                      (key, source, ids, now, 'SENDING'))
                if row.rowcount:
                    claims.append(key)
                else:
                    claims.append(None)
        return claims

    def mark(self, key, status, code=None, message_id=None):
        with self.db:
            self.db.execute('UPDATE deliveries SET status=?,code=?,message_id=? WHERE batch=?',
                            (status, code, message_id, key))

    def timing(self, key, request_at, acknowledged_at, http_seconds, status):
        # A monotonic HTTP duration is distinct from wall-clock formation lag.
        if (status not in ('SENT', 'UNKNOWN', 'REJECTED') or
                not all(_number(v) for v in (request_at, acknowledged_at, http_seconds)) or
                request_at < 0 or acknowledged_at < 0 or http_seconds < 0):
            raise ValueError('Valid delivery timing required')
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO delivery_timings SELECT ?,?,?,?,? '
                'WHERE EXISTS (SELECT 1 FROM deliveries WHERE batch=?)',
                (key, request_at, acknowledged_at, http_seconds, status, key))

    def close(self):
        self.db.close()

    def claim_forecast_minute(self, batch_key, now):
        """Reserve one actual request minute globally; never release uncertain sends."""
        if not _number(now) or now < 0:
            raise ValueError('A finite current time is required.')
        with self.db:
            row = self.db.execute('INSERT OR IGNORE INTO forecast_minutes VALUES (?,?,?)',
                                  (int(now // 60), batch_key, now))
            return row.rowcount == 1

    def trim_claim(self, key, signals):
        with self.db:
            self.db.execute('UPDATE deliveries SET ids=? WHERE batch=?',
                            (json.dumps([s.id for s in signals], separators=(',', ':')), key))

    def claim_notices(self, notices, now, policy):
        result = []
        size = 0
        for notice in notices:
            row = self.db.execute('SELECT status,sent_at,retry_at FROM notice_dispatch WHERE id=?',
                                  (notice.id,)).fetchone()
            if row and row[0] == 'SENT':
                # Recover a crash between Telegram success and policy acknowledgement.
                policy.confirm_notice(notice.id, row[1])
                continue
            if row and not (row[0] == 'RETRY' and row[2] <= now):
                continue
            if result and size + len(notice_text(notice, now)) + 2 > MAX_MESSAGE:
                break  # One chunk per poll; a 429 must never cause a long sleep.
            with self.db:
                self.db.execute('INSERT OR REPLACE INTO notice_dispatch VALUES (?,?,?,NULL,NULL,NULL,NULL)',
                                (notice.id, 'SENDING', now))
            result.append(notice)
            size += len(notice_text(notice, now)) + 2
        return result

    def mark_notices(self, notices, status, *, sent_at=None, retry_at=None, message_id=None, code=None):
        with self.db:
            self.db.executemany('''UPDATE notice_dispatch SET status=?,sent_at=?,retry_at=?,message_id=?,code=?
                WHERE id=?''', [(status, sent_at, retry_at, message_id, code, n.id) for n in notices])


class Notifier:
    def __init__(self, client, chat_id, store, clock=time.time, sleeper=time.sleep,
                 policy=None, control_client=None, multi_pair=False, require_validation=False,
                 source_poll_seconds=SOURCE_POLL_SECONDS, stop_path=None, poll_monotonic=None,
                 notification_guard=None, http_monotonic=None):
        if type(source_poll_seconds) not in (int, float) or not math.isfinite(source_poll_seconds) or not 0 < source_poll_seconds <= 10:
            raise ValueError('Source poll budget must be positive and at most ten seconds')
        self.client, self.chat_id, self.store = client, chat_id, store
        self.clock, self.sleep = clock, sleeper
        self.next_send = 0
        self.policy = policy
        self.control_client = control_client or client
        self.multi_pair = multi_pair
        self._multi_dispatcher = None
        self.require_validation = require_validation
        if notification_guard is None and require_validation:
            from .notification_guard import NotificationGuard
            notification_guard = NotificationGuard(store.folder.parent)
        self.notification_guard = notification_guard
        self.http_monotonic = http_monotonic or time.monotonic
        self.last_notification_guard = {}
        self._current_source_path = None
        self.decision_gate = None
        self.source_poll_seconds = source_poll_seconds
        self.stop_path = Path(stop_path) if stop_path is not None else store.folder / 'stop.request'
        self.poll_monotonic = poll_monotonic or time.monotonic
        self.last_poll_status = dict(state='idle', error_code=None)
        if require_validation:
            from .signal_receipts import DecisionGate
            self.decision_gate = DecisionGate(store.db)

            def qualify(db, item, now):
                from .signal_receipts import RULE_VERSION
                self._poll_check()
                evidence = self.decision_gate.validate_asset(db,item['asset'],now,item['payout'],
                    self.policy.state.get('source_key'))
                self._poll_check()
                if evidence.get('eligible') is not True:
                    return None
                return dict(model_version=RULE_VERSION,wins=evidence['wins'],n=evidence['n'],
                    hit_rate=evidence['win_rate'],wilson_lower=evidence['wilson_lower'],
                    score=evidence['lower_expected_return'])

            if policy is not None:
                policy.candidate_validator = qualify

    def _poll_check(self, *, resume=False):
        budget = _SOURCE_POLL.get()
        if budget is not None:
            budget.check(resume=resume)

    def refresh_policy(self, db, source, now):
        self._poll_check(resume=True)
        if self.policy is None:
            return []
        db.execute('BEGIN')
        try:
            notices = self.policy.refresh(db, source, now)
            self._poll_check()
            from .signal_selection import Notice, plan_direction
            return [Notice(n.id, n.kind, n.text,
                    dict(n.payload, immediate=self.policy.count_mode,
                         **plan_direction(db, n.payload.get('asset'), now)))
                    if n.kind == 'planned' else n for n in notices]
        finally:
            db.rollback()

    def dispatch_notices(self, notices):
        self._poll_check(resume=True)
        if not notices or self.clock() < self.next_send:
            return
        if self.notification_guard is not None and self.notification_guard.manual(self.clock())['paused']:
            return
        if self.notification_guard is not None:
            plans=[n.payload.get('asset') for n in notices if n.kind=='planned']
            verdicts=(self.notification_decisions(self._current_source_path, plans, self.clock())
                      if self._current_source_path is not None else {})
            notices=[n for n in notices if n.kind!='planned' or verdicts.get(n.payload.get('asset'),{}).get('eligible')]
            if not notices:return
        ready = self.store.claim_notices(notices, self.clock(), self.policy)
        # Three short plans fit together; bounding also covers a stop+replacement.
        chunks, chunk, size = [], [], 0
        for notice in ready:
            if chunk and size + len(notice_text(notice, self.clock())) + 2 > MAX_MESSAGE:
                chunks.append(chunk)
                chunk, size = [], 0
            chunk.append(notice)
            size += len(notice_text(notice, self.clock())) + 2
        if chunk:
            chunks.append(chunk)
        for chunk in chunks:
            self._poll_check(resume=True)
            wait = self.next_send - self.clock()
            if wait > 0:
                self.sleep(wait)
            if self.notification_guard is not None and self.notification_guard.manual(self.clock())['paused']:
                self.store.mark_notices(chunk, 'RETRY', retry_at=self.clock()+5,
                    code='NOTIFICATIONS_MANUALLY_PAUSED')
                return
            if self.notification_guard is not None:
                plans=[n.payload.get('asset') for n in chunk if n.kind=='planned']
                verdicts=(self.notification_decisions(self._current_source_path, plans, self.clock())
                          if self._current_source_path is not None else {})
                if any(not verdicts.get(a,{}).get('eligible') for a in plans):
                    self.store.mark_notices(chunk,'RETRY',retry_at=self.clock()+5,
                        code='DELIVERED_ANALYTICS_PAUSED')
                    return
            try:
                result = self.control_client.call('sendMessage', {
                    'chat_id': self.chat_id, 'text': '\n\n'.join(notice_text(n, self.clock()) for n in chunk),
                    'allow_paid_broadcast': False, 'link_preview_options': {'is_disabled': True}})
                if not isinstance(result, dict) or type(result.get('message_id')) is not int or result['message_id'] <= 0:
                    raise TelegramError('TELEGRAM_NOTICE_RESPONSE_INVALID', uncertain=True)
            except TelegramError as error:
                retry = error.code == 'TELEGRAM_HTTP_429' and not error.uncertain
                self.store.mark_notices(chunk, 'RETRY' if retry else 'UNKNOWN' if error.uncertain else 'REJECTED',
                    retry_at=self.clock() + (error.retry_after or 5) if retry else None, code=error.code)
                self.next_send = self.clock() + (error.retry_after or 1.1)
                if error.code in ('TELEGRAM_HTTP_400', 'TELEGRAM_HTTP_401', 'TELEGRAM_HTTP_403', 'TELEGRAM_HTTP_404'):
                    raise
                continue
            sent_at = self.clock()  # Activation follows the acknowledged announcement.
            self.next_send = sent_at + 1.1
            self.store.mark_notices(chunk, 'SENT', sent_at=sent_at, message_id=result['message_id'])
            for notice in chunk:
                self.policy.confirm_notice(notice.id, sent_at)

    def notification_decisions(self, path, assets, now):
        if self.notification_guard is None:
            return {a: dict(eligible=True, reason_codes=[]) for a in assets}
        self.last_notification_guard = self.notification_guard.evaluate(path, assets, now)
        return self.last_notification_guard

    def poll(self, path):
        self._current_source_path = Path(path).resolve()
        budget = _SourcePollBudget(self.source_poll_seconds, self.stop_path, self.poll_monotonic)
        token = _SOURCE_POLL.set(budget)
        client, control = self.client, self.control_client
        self.client = _PollClientGuard(client, budget)
        self.control_client = _PollClientGuard(control, budget)
        self.last_poll_status = dict(state='polling', error_code=None)
        try:
            budget.check()
            result = self._poll(path)
            self.last_poll_status = dict(state='ready', error_code=None)
            return result
        except (_SourcePollCancelled, sqlite3.Error):
            if budget.reason is None:
                raise
            self.last_poll_status = dict(state='unavailable', error_code=budget.reason)
            # Discard partial derived caches. Durable intents/acknowledgments
            # remain untouched and keep their original no-replay semantics.
            if self.policy is not None:
                self.policy._ranking_cache = None
                try:
                    row = self.store.db.execute('SELECT payload FROM selection_state WHERE id=1').fetchone()
                    if row is not None:
                        self.policy.state = json.loads(row[0])
                except (sqlite3.Error, ValueError, TypeError):
                    pass
            if self.decision_gate is not None:
                self.decision_gate.cache.clear()
            return 0
        finally:
            self.last_poll_status.update(at_utc=datetime.now(timezone.utc).isoformat(),
                elapsed_seconds=max(0, self.poll_monotonic()-budget.started),
                budget_seconds=self.source_poll_seconds, read_only_source=True,
                acknowledged_messages=budget.acknowledged_messages)
            self.last_poll_status['notification_guard'] = self.last_notification_guard
            self.client, self.control_client = client, control
            _SOURCE_POLL.reset(token)

    def _poll(self, path):
        if self.multi_pair:
            if self._multi_dispatcher is None:
                from .multi_notifications import MultiDispatcher
                self._multi_dispatcher = MultiDispatcher(self)
            return self._multi_dispatcher.poll(path)
        source = hashlib.sha256(str(Path(path).resolve()).encode('utf-8')).hexdigest()
        db = open_source(path)
        try:
            cursor = self.store.cursor(source, db)
            notices = self.refresh_policy(db, source, self.clock())
            self.dispatch_notices(notices)
            db.execute('BEGIN')
            active = self.policy.active(self.clock()) if self.policy else None
            high, signals = read_signals(db, cursor, self.clock(),
                                         set(active) if active is not None else None)
            if active is not None:
                signals = [s for s in signals if s.created >= active[s.asset]['activation_at']]
            db.rollback()
            allowed = self.notification_decisions(path, [s.asset for s in signals], self.clock())
            signals = [s for s in signals if allowed.get(s.asset, {}).get('eligible')]
            batches = list(message_batches(signals, self.clock()))
            claims = self.store.claim(source, high, batches, self.clock())
            sent = 0
            for (batch, text), key in zip(batches, claims):
                self._poll_check(resume=True)
                if key is None:
                    continue
                wait = self.next_send - self.clock()
                if wait > MAX_AGE or wait > MAX_AGE - max(self.clock() - s.created for s in batch):
                    self.store.mark(key, 'SKIPPED', 'RATE_LIMIT_FRESHNESS')
                    continue
                if wait > 0:
                    self.sleep(wait)
                now = self.clock()
                if self.policy:
                    self.refresh_policy(db, source, now)
                    active = self.policy.active(now)
                    batch = [s for s in batch if s.asset in active and
                             s.created >= active[s.asset]['activation_at']]
                    if not batch:
                        self.store.mark(key, 'SKIPPED', 'SERIES_STOPPED')
                        continue
                # Fresh read immediately before the HTTP request, including the
                # first request after a previous chunk or rate-limit response.
                db.execute('BEGIN')
                ready = [s for s in batch if 0 <= now - s.created <= MAX_AGE and
                         fresh_market(db, s.asset, s.created, s.entry_ts, now)]
                usable = bool(ready) if self.policy else len(ready) == len(batch)
                db.rollback()
                if not usable:
                    self.store.mark(key, 'SKIPPED', 'STALE_BEFORE_SEND')
                    continue
                if self.policy:
                    # Keep all candidates through the final refresh so a removed
                    # top pair can fall back to another ready pair.
                    reserve_at = self.clock()
                    if not self.store.claim_forecast_minute(key, reserve_at):
                        self.store.mark(key, 'SKIPPED', 'FORECAST_MINUTE_LIMIT')
                        continue
                    now = self.clock()
                    if int(now // 60) != int(reserve_at // 60):
                        self.store.mark(key, 'SKIPPED', 'MINUTE_CHANGED_DURING_CLAIM')
                        continue
                    self.refresh_policy(db, source, now)
                    active = self.policy.active(now)
                    db.execute('BEGIN')
                    try:
                        ready = [s for s in ready if s.asset in active and
                            s.created >= active[s.asset]['activation_at'] and
                            0 <= now-s.created <= MAX_AGE and
                            fresh_market(db, s.asset, s.created, s.entry_ts, now)]
                        ready.sort(key=lambda s: (0 if active[s.asset].get('phase') == 'finishing' else 1,
                            active[s.asset].get('finish_until') or float('inf'), -active[s.asset]['score'],
                            -active[s.asset]['current_payout'], -active[s.asset]['hit_rate'],
                            -active[s.asset]['n'], s.asset))
                        batch = ready[:1]
                        if batch:
                            from .price_spikes import detect_spike
                            spikes = {s.asset: detect_spike(db, s.asset, s.created) for s in batch}
                            text = selected_message(batch, active, spikes)
                    finally:
                        db.rollback()
                    if not batch:
                        self.store.mark(key, 'SKIPPED', 'STALE_OR_STOPPED_AFTER_MINUTE_CLAIM')
                        continue
                    self.store.trim_claim(key, batch)
                request_at = self.clock()
                allowed = self.notification_decisions(path, [s.asset for s in batch], request_at)
                if any(not allowed.get(s.asset, {}).get('eligible') for s in batch):
                    self.store.mark(key, 'SKIPPED', 'NOTIFICATION_PAUSED_BEFORE_REQUEST')
                    continue
                if self.policy and (int(request_at // 60) != int(reserve_at // 60) or
                                    any(not self.policy.signal_allowed(s.asset, request_at) for s in batch) or
                                    any(not 0 <= request_at-s.created <= MAX_AGE for s in batch)):
                    self.store.mark(key, 'SKIPPED', 'MINUTE_CHANGED_OR_STALE_BEFORE_REQUEST')
                    continue
                self.next_send = request_at + 1.1  # One private chat, no paid broadcasts.
                http_started = self.http_monotonic()
                try:
                    result = self.client.call('sendMessage', {
                        'chat_id': self.chat_id, 'text': text, 'allow_paid_broadcast': False,
                        'link_preview_options': {'is_disabled': True},
                    })
                    if not isinstance(result, dict) or type(result.get('message_id')) is not int or result['message_id'] <= 0:
                        raise TelegramError('TELEGRAM_SEND_RESPONSE_INVALID', uncertain=True)
                except TelegramError as error:
                    self.store.timing(key, request_at, self.clock(),
                        max(0, self.http_monotonic()-http_started),
                        'UNKNOWN' if error.uncertain else 'REJECTED')
                    self.store.mark(key, 'UNKNOWN' if error.uncertain else 'REJECTED', error.code)
                    if error.retry_after:
                        self.next_send = self.clock() + error.retry_after
                    if error.code in ('TELEGRAM_HTTP_400', 'TELEGRAM_HTTP_401', 'TELEGRAM_HTTP_403', 'TELEGRAM_HTTP_404'):
                        raise
                    continue
                self.store.timing(key, request_at, self.clock(),
                    max(0, self.http_monotonic()-http_started), 'SENT')
                self.store.mark(key, 'SENT', message_id=result['message_id'])
                sent += len(batch)
            if self.policy:
                self.dispatch_notices(self.refresh_policy(db, source, self.clock()))
            return sent
        finally:
            db.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description='Сигналы SignalDesk на 1 минуту в Telegram.')
    parser.add_argument('--folder', type=Path, help='Папка с analysis.sqlite3; иначе активная сессия.')
    parser.add_argument('--preview', action='store_true', help='Только локальный просмотр, без Telegram.')
    parser.add_argument('--once', action='store_true', help='Одна проверка вместо фонового ожидания.')
    parser.add_argument('--stop', action='store_true', help='Остановить только отправитель Telegram.')
    parser.add_argument('--duration', type=float, default=43200, help='Время работы в секундах, до 12 часов.')
    args = parser.parse_args(argv)
    if not math.isfinite(args.duration) or not 1 <= args.duration <= 43200:
        parser.error('--duration: от 1 до 43200 секунд')
    from .credentials import CredentialError
    from .telegram_setup import SetupError, default_folder, load_config, load_token
    folder = default_folder()
    if args.stop:
        folder.mkdir(parents=True, exist_ok=True)
        (folder / 'stop.request').write_text('stop\n', encoding='ascii')
        print('Запрошена остановка отправителя Telegram.')
        return 0
    store, lock = None, None
    try:
        path = resolve_source(args.folder)
        if args.preview:
            from .signal_selection import rank_candidates
            db = open_source(path)
            try:
                db.execute('BEGIN')
                candidates = rank_candidates(db, time.time())[:3]
                print('Предпросмотр отбора трёх пар, без отправок:')
                for item in candidates:
                    print(f"{asset_label(item['asset'])}: выплата {item['payout']:g}%, "
                          f"история {item['hit_rate']:.1%} ({item['wins']}/{item['n']})")
                if not candidates:
                    print('Недостаточно подходящих пар с актуальной выплатой и статистикой.')
            finally:
                db.close()
            return 0
        config = load_config(folder)
        token = load_token()
        client = TelegramClient(token)
        control_client = TelegramClient(token, timeout=10)
        me = control_client.call('getMe')
        if not isinstance(me, dict) or me.get('id') != config['bot_id'] or me.get('is_bot') is not True:
            raise ValueError('Токен относится к другому боту. Повторите настройку Telegram.')
        lock = InstanceLock(folder / 'notifier.lock')
        if not lock.acquire():
            raise ValueError('Отправитель Telegram уже запущен.')
        stop = folder / 'stop.request'
        stop.unlink(missing_ok=True)
        store = DeliveryStore(folder, path)
        from .signal_selection import SelectionPolicy
        policy = SelectionPolicy(store.db)
        notifier = Notifier(client, config['chat_id'], store, policy=policy,
                            control_client=control_client, multi_pair=True, require_validation=True)
        deadline = time.monotonic() + args.duration
        print('Telegram: проверенные сигналы, контроль живых данных и подтверждённые квитанции для DEMO. Ctrl+C — остановка.')
        last_status = 0
        while not stop.exists() and time.monotonic() < deadline:
            # Following the pointer supports the next explicitly started session.
            path = resolve_source(args.folder)
            count = notifier.poll(path)
            from .atomic_status import atomic_json
            atomic_json(folder / 'poll_status.json', notifier.last_poll_status)
            if count:
                print(f'Отправлено сигналов: {count}.')
            available = notifier.last_poll_status['state'] != 'unavailable'
            if available and time.monotonic() - last_status >= 10:
                snapshot = policy.snapshot(time.time())
                snapshot['at_utc'] = datetime.now(timezone.utc).isoformat()
                temporary = folder / 'selection_status.tmp'
                temporary.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2), encoding='utf-8')
                temporary.replace(folder / 'selection_status.json')
                last_status = time.monotonic()
            if args.once:
                break
            retry_until = time.monotonic() + (0.5 if available else 5)
            while not stop.exists() and time.monotonic() < min(retry_until, deadline):
                time.sleep(max(0, min(.2, retry_until-time.monotonic())))
        return 0
    except SetupError:
        print('Telegram ещё не настроен. Запустите SETUP_TELEGRAM.cmd.')
        return 1
    except CredentialError:
        print('Telegram: не удалось прочитать токен из защищённого хранилища. Повторите настройку.')
        return 1
    except (OSError, sqlite3.Error, ValueError, TelegramError) as error:
        message = str(error) if isinstance(error, (ValueError, TelegramError)) else 'Не удалось прочитать базу или журнал Telegram.'
        print('Telegram: ' + message)
        return 1
    except KeyboardInterrupt:
        print('Отправитель Telegram остановлен.')
        return 0
    finally:
        if store:
            store.close()
        if lock:
            lock.close()


if __name__ == '__main__':
    # MultiDispatcher imports the canonical module. Delegate the CLI there so
    # its ContextVar and TelegramError class are the same objects as ours.
    from .telegram_notify import main as canonical_main
    raise SystemExit(canonical_main())
