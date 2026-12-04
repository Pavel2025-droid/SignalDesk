"""Read-only Pocket Option demo feed. Network thread never touches Tk or SQLite.

The HAR is read locally. Only demo auth, quote subscriptions from the public
server catalogue and selected-chart history requests can be sent.
Credentials and exception text are never emitted.
"""
from __future__ import annotations

import json
import math
import queue
import re
import threading
import time
from dataclasses import dataclass, field
from collections import deque
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

HOST = 'demo-api-eu.po.market'
ASSET = 'EURUSD_otc'
# This specific demo endpoint was independently measured on 2026-11-23 to
# encode quote timestamps as UTC+02 values. HTTP Date and Kraken Time agreed
# with the PC's UTC clock. This is explicit source normalization, not clock
# drift estimation; both raw and normalized timestamps are retained.
SOURCE_TIME_OFFSET = 7200
MAX_FRAME = 8 * 1024 * 1024
MAX_ROWS = 10000
MAX_ASSETS = 500
BATCH_INTERVAL = 0.25
SUBSCRIBE_INTERVAL = 0.05
SYMBOL_PATTERN = r'#?[A-Za-z0-9_.-]{1,80}'
AUTH_TIMEOUT = 15
STREAM_TIMEOUT = 30
FRESH_SECONDS = 10
DETAILS = {
    'connecting': 'Подключение к Pocket Option DEMO…',
    'authenticating': 'Проверка демосессии…',
    'waiting': 'Сессия принята. Ожидание новых котировок…',
    'live': 'Котировки Pocket Option DEMO поступают.',
    'stale': 'Нет свежих котировок. Ожидание восстановления…',
    'reconnecting': 'Связь прервана. Повторное подключение…',
    'auth_required': 'Демосессия отклонена или истекла. Выберите новый HAR с демосчёта.',
    'stopped': 'Получение котировок остановлено.',
    'error': 'Подключение остановлено. Проверьте HAR и повторите подключение.',
}


class FeedError(Exception):
    """An error whose original text must never be shown or logged."""


class AuthError(FeedError):
    pass


class ProtocolError(FeedError):
    pass


class ClockError(ProtocolError):
    pass


class TransportError(FeedError):
    pass


class QueueOverflow(FeedError):
    pass


@dataclass(frozen=True)
class Configuration:
    url: str
    origin: str
    auth: str = field(repr=False)
    user_agent: str | None = field(default=None, repr=False)


def configuration(path):
    """Accept only the observed demo endpoint and captured demo auth."""
    source = Path(path)
    if source.stat().st_size > 64 * 1024 * 1024:
        raise ProtocolError()
    document = json.loads(source.read_text(encoding='utf-8-sig'))
    entries = document.get('log', {}).get('entries', [])
    if not isinstance(entries, list):
        raise ProtocolError()
    for entry in entries:
        request = entry.get('request', {})
        parsed = urlsplit(request.get('url', ''))
        if parsed.hostname != HOST:
            continue
        if (parsed.scheme != 'wss' or parsed.path != '/socket.io/'
                or parsed.username or parsed.password or parsed.port not in (None, 443)
                or parsed.fragment
                or parse_qs(parsed.query, keep_blank_values=True) != {
                    'EIO': ['4'], 'transport': ['websocket']}):
            raise ProtocolError()
        headers = {h['name'].lower(): h['value'] for h in request.get('headers', [])}
        origin = headers.get('origin', '')
        if origin not in ('https://pocketoption.com', 'https://pocketoption.com/'):
            raise ProtocolError()
        agent = headers.get('user-agent')
        if agent is not None and (not isinstance(agent, str) or len(agent) > 2048
                                  or '\r' in agent or '\n' in agent):
            raise ProtocolError()
        auth = None
        for message in entry.get('_webSocketMessages', []):
            data = message.get('data', '')
            if (message.get('type') != 'send' or message.get('opcode') != 1
                    or not isinstance(data, str) or not data.startswith('42[')):
                continue
            packet = json.loads(data[2:])
            if not isinstance(packet, list) or len(packet) != 2:
                continue
            name, payload = packet
            if name == 'auth':
                if (not isinstance(payload, dict) or type(payload.get('isDemo')) is not int
                        or payload['isDemo'] != 1):
                    raise AuthError()
                session = payload.get('session')
                if not isinstance(session, str) or not 1 <= len(session) <= 32768:
                    raise AuthError()
                auth = '42' + json.dumps(['auth', payload], separators=(',', ':'))
        if auth:
            # Rebuild the endpoint; no captured credentials/query parameters are reused.
            return Configuration(f'wss://{HOST}/socket.io/?EIO=4&transport=websocket',
                                 origin.rstrip('/'), auth, agent)
    raise ProtocolError()


class QuoteDecoder:
    """Socket.IO events with one native binary attachment; heartbeat is transparent."""
    def __init__(self):
        self.pending = None

    def feed(self, data):
        if not isinstance(data, (str, bytes)) or len(data) > MAX_FRAME:
            raise ProtocolError()
        if isinstance(data, bytes):
            event, self.pending = self.pending, None
            if event is None:
                raise ProtocolError()
            # Auth/account/asset metadata is deliberately not JSON-decoded.
            if event not in ('updateStream', 'updateHistoryNewFast', 'updateAssets'):
                return []
            return [(event, json.loads(data.decode('utf-8')))]
        if data == '2' or data == '3':
            return []
        if not data.startswith(('42[', '451-[')):
            if data.startswith(('42', '45')):
                raise ProtocolError()
            return []
        if self.pending is not None:
            raise ProtocolError()
        binary = data.startswith('451-')
        packet = json.loads(data[4:] if binary else data[2:])
        if (not isinstance(packet, list) or not packet or not isinstance(packet[0], str)
                or len(packet) > 2):
            raise ProtocolError()
        event = packet[0]
        payload = packet[1] if len(packet) == 2 else None
        if binary:
            if payload != {'_placeholder': True, 'num': 0}:
                raise ProtocolError()
            self.pending = event
            return [(event, None)] if event == 'successauth' else []
        return [(event, payload)]


def assets_from_event(payload):
    """Decode the public Gc(row) schema used by Pocket Option's main.js.

    row[1] symbol, row[2] label, row[3] type, row[14] active.
    The browser's subscribeAsset(symbol) sends the symbol as a plain string.
    """
    if not isinstance(payload, list) or len(payload) > MAX_ASSETS:
        raise ProtocolError()
    result = []
    seen = set()
    for row in payload:
        if (not isinstance(row, list) or len(row) < 15
                or not isinstance(row[1], str) or not re.fullmatch(SYMBOL_PATTERN, row[1])
                or not isinstance(row[2], str) or not 1 <= len(row[2]) <= 160
                or not isinstance(row[3], str) or not 1 <= len(row[3]) <= 40
                or type(row[14]) is not bool or row[1] in seen):
            raise ProtocolError()
        seen.add(row[1])
        result.append({'symbol': row[1], 'name': row[2], 'category': row[3],
                       'available': row[14]})
    return result


def quotes_from_event(event, payload, now=None, offset=0):
    """Normalize the documented source offset, retaining precision and raw time."""
    if type(offset) is not int or offset not in (0, SOURCE_TIME_OFFSET):
        raise ClockError()
    now = time.time() if now is None else now
    if event == 'updateHistoryNewFast':
        if (not isinstance(payload, dict) or not isinstance(payload.get('asset'), str)
                or not re.fullmatch(SYMBOL_PATTERN, payload['asset'])):
            raise ProtocolError()
        rows = payload.get('history', [])
        if not isinstance(rows, list) or len(rows) > MAX_ROWS:
            raise ProtocolError()
        normalized = []
        for row in rows:
            if not isinstance(row, list) or len(row) != 2:
                raise ProtocolError()
            normalized.append([payload['asset'], *row])
        rows, kind = normalized, 'history'
    elif event == 'updateStream':
        rows, kind = payload, 'stream'
    else:
        return []
    if not isinstance(rows, list) or len(rows) > MAX_ROWS:
        raise ProtocolError()
    result = []
    for row in rows:
        if not isinstance(row, list) or len(row) != 3:
            raise ProtocolError()
        asset, ts, price = row
        if not isinstance(asset, str) or not re.fullmatch(SYMBOL_PATTERN, asset):
            raise ProtocolError()
        try:
            valid = all(type(value) in (int, float) and math.isfinite(value) and value > 0
                        for value in (ts, price))
        except OverflowError:
            valid = False
        if not valid:
            raise ProtocolError()
        normalized_ts = ts - offset
        if normalized_ts <= 0 or normalized_ts > now + 30:
            raise ClockError()
        result.append({'asset': asset, 'ts': float(normalized_ts), 'raw_ts': float(ts),
                       'price': float(price), 'kind': kind})
    return result


class LiveFeed:
    """One-use background receiver. Consume events from Tk's main thread."""
    asset = ASSET

    def __init__(self, har_path, *, connector=None, monotonic=None, wall_clock=None,
                 timestamp_offset=SOURCE_TIME_OFFSET):
        if type(timestamp_offset) is not int or timestamp_offset not in (0, SOURCE_TIME_OFFSET):
            raise ClockError()
        self.har_path = Path(har_path)
        self.timestamp_offset = self._timestamp_offset = timestamp_offset
        # At four batches/second this tolerates about two minutes of a busy
        # desktop (e.g. native file dialogs/accessibility inspection), while
        # remaining bounded. No quote is silently dropped on exhaustion.
        self.events = queue.Queue(maxsize=512)
        self._connector = connector
        self._clock = monotonic or time.monotonic
        self._wall = wall_clock or time.time
        self._stop = threading.Event()
        self._thread = None
        self._socket = None
        self.asset = ASSET
        self.catalogue = ()
        self._selection = queue.Queue(maxsize=1)
        self._catalogue_lock = threading.Lock()

    def select_asset(self, symbol):
        """Queue a history request; the network thread owns every socket send."""
        if not isinstance(symbol, str) or not re.fullmatch(SYMBOL_PATTERN, symbol):
            return False
        with self._catalogue_lock:
            if not any(a['symbol'] == symbol and a['available'] for a in self.catalogue):
                return False
            self.asset = symbol
        # Only the latest chart selection matters; this queue contains no quotes.
        try:
            self._selection.get_nowait()
        except queue.Empty:
            pass
        try:
            self._selection.put_nowait(symbol)
        except queue.Full:
            return False
        return True

    def start(self):
        if self._thread is not None:
            raise RuntimeError('Create a new LiveFeed to reconnect')
        self._thread = threading.Thread(target=self._run, name='PocketOptionDemo', daemon=True)
        self._thread.start()

    def is_alive(self):
        return self._thread is not None and self._thread.is_alive()

    def stop(self):
        self._stop.set()
        connection = self._socket
        if connection is not None:
            try:
                connection.abort()
            except Exception:
                pass

    def _publish(self, event):
        try:
            self.events.put_nowait(event)
        except queue.Full:
            raise QueueOverflow() from None

    def _state(self, state):
        self._publish({'type': 'state', 'state': state, 'detail': DETAILS[state]})

    def _terminal(self, state, detail=None):
        event = {'type': 'state', 'state': state, 'detail': detail or DETAILS[state]}
        try:
            self.events.put_nowait(event)
        except queue.Full:
            # Explicitly report loss and stop; never silently drop quote batches.
            while True:
                try:
                    self.events.get_nowait()
                except queue.Empty:
                    break
            self.events.put_nowait({'type': 'state', 'state': 'error',
                                   'detail': 'Очередь котировок переполнена. Поток остановлен; часть данных не сохранена.'})

    def _run(self):
        terminal = 'stopped'
        terminal_detail = None
        if self._stop.is_set():
            self._terminal(terminal)
            return
        try:
            config = configuration(self.har_path)
            if self._connector is None:
                try:
                    import websocket
                except ImportError:
                    self._terminal('error', 'Не установлен websocket-client. Повторите INSTALL.cmd.')
                    return
                self._connector = websocket.create_connection
            failures = 0
            while not self._stop.is_set():
                try:
                    self._state('connecting')
                    self._session(config)
                    if not self._stop.is_set():
                        raise TransportError()
                except (AuthError, ProtocolError, QueueOverflow, ValueError, TypeError, KeyError, UnicodeError):
                    raise
                except Exception as error:
                    if self._stop.is_set():
                        break
                    # HTTP authentication rejection is permanent. Never show headers/body.
                    if getattr(error, 'status_code', None) in (401, 403):
                        raise AuthError() from None
                    if failures >= 5:
                        raise FeedError() from None
                    self._state('reconnecting')
                    if self._stop.wait(2 ** failures):
                        break
                    failures += 1
        except AuthError:
            terminal = 'auth_required'
        except QueueOverflow:
            terminal = 'error'
            terminal_detail = 'Не удаётся сохранять котировки вовремя. Буфер заполнен; подключитесь заново.'
        except ClockError:
            terminal = 'error'
            terminal_detail = 'Неверное время источника. Поток остановлен; требуется проверка смещения времени Pocket Option.'
        except ProtocolError:
            terminal = 'error'
            terminal_detail = 'Формат данных сервера не поддержан. Подключитесь заново; при повторении обновите HAR.'
        except Exception:
            terminal = 'stopped' if self._stop.is_set() else 'error'
        self._terminal(terminal, terminal_detail)

    def _session(self, config):
        options = {'origin': config.origin, 'timeout': 2, 'redirect_limit': 0,
                   'enable_multithread': True, 'http_no_proxy': [HOST]}
        if config.user_agent:
            options['header'] = {'User-Agent': config.user_agent}
        connection = self._connector(config.url, **options)
        self._socket = connection
        decoder = QuoteDecoder()
        started = self._clock()
        last_frame = started
        last_fresh = None
        authenticated = False
        auth_sent = namespace_sent = False
        state = 'authenticating'
        catalogue_received = False
        desired, subscribed = set(), set()
        actions = deque()
        next_action = started
        selected = self.asset
        requested_history = None
        pending_quotes = []
        pending_received = started
        last_flush = started

        def emit_quotes():
            nonlocal pending_quotes, last_flush
            if pending_quotes:
                self._publish({'type': 'quotes', 'quotes': pending_quotes,
                               'received_monotonic': pending_received})
                pending_quotes = []
            last_flush = self._clock()

        try:
            if self._stop.is_set():
                connection.abort()
            settimeout = getattr(connection, 'settimeout', None)
            if callable(settimeout):
                settimeout(0.2)
            self._state(state)
            while not self._stop.is_set():
                now = self._clock()
                if now - last_flush >= BATCH_INTERVAL:
                    emit_quotes()
                if not authenticated and now - started >= AUTH_TIMEOUT:
                    raise AuthError()
                if now - last_frame >= STREAM_TIMEOUT:
                    raise TransportError()
                if authenticated and not catalogue_received and now - started >= STREAM_TIMEOUT:
                    raise ProtocolError()
                if authenticated and desired and now - (last_fresh or started) >= STREAM_TIMEOUT:
                    raise TransportError()
                if authenticated and desired and now - (last_fresh or started) > FRESH_SECONDS and state != 'stale':
                    state = 'stale'
                    self._state(state)
                try:
                    latest_selection = self._selection.get_nowait()
                except queue.Empty:
                    pass
                else:
                    if latest_selection in desired:
                        selected = latest_selection
                if authenticated and catalogue_received:
                    if actions and now >= next_action:
                        action, symbol = actions.popleft()
                        if action == 'subscribeSymbol' and symbol in desired and symbol not in subscribed:
                            connection.send('42' + json.dumps([action, symbol], separators=(',', ':')))
                            subscribed.add(symbol)
                        elif action == 'unSubscribeSymbol' and symbol not in desired and symbol in subscribed:
                            connection.send('42' + json.dumps([action, symbol], separators=(',', ':')))
                            subscribed.remove(symbol)
                        next_action = now + SUBSCRIBE_INTERVAL
                    if selected in subscribed and selected != requested_history:
                        connection.send('42' + json.dumps(['changeSymbol', {'asset': selected, 'period': 60}],
                                                        separators=(',', ':')))
                        requested_history = selected
                try:
                    data = connection.recv()
                except Exception as error:
                    if isinstance(error, TimeoutError) or type(error).__name__ == 'WebSocketTimeoutException':
                        continue
                    raise
                if data in ('', b'', None):
                    raise TransportError()
                last_frame = self._clock()
                if isinstance(data, str):
                    if data.startswith('0{') and not namespace_sent:
                        if not isinstance(json.loads(data[1:]), dict):
                            raise ProtocolError()
                        connection.send('40')
                        namespace_sent = True
                    elif data.startswith('40') and namespace_sent and not auth_sent:
                        connection.send(config.auth)
                        auth_sent = True
                    elif data == '2':
                        connection.send('3')
                    elif data.startswith('44'):
                        raise AuthError()
                    elif data == '41':
                        raise TransportError()
                for event, payload in decoder.feed(data):
                    if event in ('errorauth', 'failauth'):
                        raise AuthError()
                    if event == 'successauth' and not authenticated:
                        if not auth_sent:
                            raise ProtocolError()
                        authenticated = True
                        state = 'waiting'
                        self._state(state)
                    if event == 'updateAssets' and payload is not None:
                        catalogue = assets_from_event(payload)
                        available = {a['symbol'] for a in catalogue if a['available']}
                        catalogue_received = True
                        with self._catalogue_lock:
                            if self.asset not in available and available:
                                self.asset = sorted(available)[0]
                            selected = self.asset
                            changed = tuple(catalogue) != self.catalogue
                            self.catalogue = tuple(catalogue)
                        desired = available
                        actions = deque([('unSubscribeSymbol', s) for s in sorted(subscribed - desired)] +
                                        [('subscribeSymbol', s) for s in sorted(desired - subscribed,
                                           key=lambda s: (s != selected, s))])
                        if changed:
                            self._publish({'type': 'assets', 'assets': catalogue, 'selected': selected})
                        continue
                    if not authenticated or payload is None:
                        continue
                    quotes = quotes_from_event(event, payload, self._wall(), offset=self._timestamp_offset)
                    quotes = [q for q in quotes if q['asset'] in desired and q['asset'] in subscribed]
                    if quotes:
                        pending_quotes.extend(quotes)
                        pending_received = last_frame
                        if len(pending_quotes) > MAX_ROWS * 2:
                            raise QueueOverflow()
                        if any(q['kind'] == 'stream' and abs(self._wall() - q['ts']) <= FRESH_SECONDS for q in quotes):
                            last_fresh = self._clock()
                            if state != 'live':
                                state = 'live'
                                self._state(state)
        finally:
            self._socket = None
            try:
                emit_quotes()
            finally:
                try:
                    connection.close(timeout=0)
                except Exception:
                    pass
