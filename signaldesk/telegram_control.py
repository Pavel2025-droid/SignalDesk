"""Owner-only, durable Telegram controls for the analytics/notification process.

This module contains no broker/order or model-promotion interface.  A manual
resume only clears the manual notification pause; every other gate still runs.
Telegram acknowledgement means API acceptance, not arrival on the owner's phone.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re
import sqlite3
import time

from .atomic_status import atomic_json
from .instance import InstanceLock

MAX_JSON = 2_000_000
MAX_COMMAND_AGE = 300
MAX_FUTURE_SKEW = 5
MAX_UPDATE_ID = 2**63 - 2
STATUS = 'control_status.json'
STOP = 'control.stop.request'
COMMANDS = frozenset(('status', 'stats', 'pairs', 'errors', 'pause', 'resume', 'report', 'help', 'start'))
HELP = ('SignalDesk: /status — состояние; /stats — доставленные сигналы; '
        '/pairs — описательная статистика пар; /errors — коды ошибок; '
        '/pause — пауза сигналов; /resume — снять ручную паузу; /report — отчёт. '
        'Управление торговлей не предусмотрено.')


def _number(value):
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except (OverflowError, ValueError, TypeError):
        return False


def _positive_id(value):
    return type(value) is int and 0 < value <= MAX_UPDATE_ID


def _read(path, limit=MAX_JSON):
    try:
        if path.is_symlink() or path.stat().st_size > limit:
            return None
        with path.open('rb') as stream:
            raw = stream.read(limit + 1)
        if len(raw) > limit:
            return None
        def invalid_constant(value):
            raise ValueError('Non-finite JSON')
        result = json.loads(raw.decode('utf-8-sig'), parse_constant=invalid_constant)
        return result if isinstance(result, dict) else None
    except (OSError, ValueError, UnicodeError):
        return None


def read_manual_pause(root, now=None):
    """Read only the manual pause.  Missing is off; malformed fails closed.

    ``root`` is SignalDesk's DataRoot, not its telegram subdirectory.  A pause
    does not expire.  Wall-clock rollback may withhold a resume, never clear it.
    """
    now = time.time() if now is None else now
    if not _number(now) or now <= 0:
        return dict(paused=True, valid=False, reason_codes=['CONTROL_CLOCK_INVALID'])
    path = Path(root) / 'telegram' / 'control.json'
    try:
        missing = not path.exists() and not path.is_symlink()
    except OSError:
        missing = False
    if missing:
        return dict(paused=False, valid=True, reason_codes=[], changed_at=None, update_id=None)
    state = _read(path, 16384)
    if (state is None or state.get('version') != 1 or type(state.get('version')) is not int
            or type(state.get('notifications_paused')) is not bool
            or not _number(state.get('changed_at')) or not 0 < state['changed_at'] <= now + MAX_FUTURE_SKEW
            or not _positive_id(state.get('update_id'))):
        return dict(paused=True, valid=False, reason_codes=['CONTROL_STATE_UNAVAILABLE'])
    return dict(paused=state['notifications_paused'], valid=True,
                reason_codes=['MANUAL_NOTIFICATION_PAUSE'] if state['notifications_paused'] else [],
                changed_at=state['changed_at'], update_id=state['update_id'])


def _safe_code(value, fallback='UNAVAILABLE'):
    return value if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9_]{1,64}', value) else fallback


def _stamp(value):
    try:
        stamp = datetime.fromisoformat(value.replace('Z', '+00:00')).timestamp()
        return stamp if math.isfinite(stamp) else None
    except (ValueError, TypeError, AttributeError, OverflowError):
        return None


def _fmt(value, precision=4):
    if not _number(value):
        return 'н/д'
    text = f'{value:.{precision}f}'
    return text if len(text) <= 32 else 'н/д'


def _count(value):
    return str(value) if type(value) is int and 0 <= value <= 2**63-1 else 'н/д'


def _source_identity(path):
    stat = path.stat()
    return dict(path=str(path.resolve()), device=stat.st_dev, inode=stat.st_ino)


def _control_storage(folder, root):
    """Reject storage aliases before SQLite, lock or status writes can begin."""
    folder, root = Path(folder).resolve(), Path(root).resolve()
    state = root/'telegram'
    try:
        if state.is_symlink() or state.resolve() != state:
            raise ValueError('CONTROL_STORAGE_ALIAS')
        protected = (folder/'analysis.sqlite3', state/'delivery.sqlite3')
        names = ('control.sqlite3', 'control.sqlite3-journal', 'control.sqlite3-wal',
                 'control.sqlite3-shm', 'control.lock', STOP)
        for name in names:
            path = state/name
            if path.is_symlink():
                raise ValueError('CONTROL_STORAGE_ALIAS')
            if path.exists() and any(target.exists() and path.samefile(target) for target in protected):
                raise ValueError('CONTROL_STORAGE_ALIAS')
        return state
    except OSError:
        raise ValueError('CONTROL_STORAGE_UNAVAILABLE') from None


class ControlWorker:
    """Injectable worker; tests use fake clients, clock and temporary folders."""
    def __init__(self, folder, root, client, owner_id, *, bot_username=None, bot_id=None, clock=time.time):
        if not _positive_id(owner_id):
            raise ValueError('Positive paired owner ID required')
        if bot_username is not None and (not isinstance(bot_username, str)
                or not re.fullmatch(r'[A-Za-z0-9_]{5,32}', bot_username)):
            raise ValueError('Invalid bot username')
        if bot_id is not None and not _positive_id(bot_id):
            raise ValueError('Invalid paired bot ID')
        self.folder, self.root = Path(folder).resolve(), Path(root).resolve()
        self.state = _control_storage(self.folder, self.root)
        self.state.mkdir(parents=True, exist_ok=True)
        _control_storage(self.folder, self.root)
        self.client, self.owner_id, self.bot_username, self.clock = client, owner_id, bot_username, clock
        self.poll_transport = None
        self.db = sqlite3.connect(self.state / 'control.sqlite3', timeout=1)
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS commands(
              update_id INTEGER PRIMARY KEY,command TEXT NOT NULL,message_at REAL NOT NULL,
              claimed_at REAL NOT NULL,state TEXT NOT NULL,reply TEXT,message_id INTEGER,error_code TEXT);
        ''')
        pairing = dict(owner_id=owner_id, bot_id=bot_id)
        bound = self._meta('pairing')
        if bound is not None and bound != pairing:
            self.db.close()
            raise ValueError('CONTROL_PAIRING_BINDING_MISMATCH')
        with self.db:
            self._set_meta('pairing', pairing)
        self.webhook_checked = False
        # A request marked SENDING may already have reached Telegram.  Preserve
        # the uncertainty; never automatically send this reply a second time.
        with self.db:
            self.db.execute("UPDATE commands SET state='UNKNOWN',error_code='CONTROL_REPLY_INTERRUPTED' WHERE state='SENDING'")

    def close(self):
        self.db.close()

    def _meta(self, key, default=None):
        row = self.db.execute('SELECT value FROM meta WHERE key=?', (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def _set_meta(self, key, value):
        self.db.execute('INSERT OR REPLACE INTO meta VALUES (?,?)', (key, json.dumps(value, allow_nan=False)))

    def _advance(self, update_id):
        current = self._meta('next_offset', 0)
        if type(current) is not int or current < 0:
            raise ValueError('Invalid durable control offset')
        self._set_meta('next_offset', max(current, update_id + 1))

    def _status(self, state, *, code=None, processed=0, replies=0):
        value = dict(at_utc=datetime.fromtimestamp(self.clock(), timezone.utc).isoformat(),
                     state=state, mode='OWNER_ANALYTICS_CONTROL_ONLY', trading_enabled=False,
                     processed=processed, replies=replies, next_offset=self._meta('next_offset', 0),
                     manual_pause=read_manual_pause(self.root, self.clock())['paused'])
        if code:
            value['error_code'] = _safe_code(code)
        if self.poll_transport is not None:
            value['command_poll'] = dict(self.poll_transport.stats)
        atomic_json(self.state / STATUS, value)
        return value

    def _owned_command(self, update, now):
        message = update.get('message')
        if not isinstance(message, dict):
            return None
        chat, sender = message.get('chat'), message.get('from')
        if (not isinstance(chat, dict) or not isinstance(sender, dict)
                or chat.get('type') != 'private' or type(chat.get('id')) is not int
                or chat['id'] != self.owner_id or type(sender.get('id')) is not int
                or sender['id'] != self.owner_id or sender.get('is_bot') is not False
                or any(k in message for k in ('forward_origin', 'forward_date', 'forward_from',
                                              'forward_from_chat', 'via_bot', 'sender_chat'))
                or message.get('is_automatic_forward') is True):
            return None
        stamp = message.get('date')
        text = message.get('text')
        if (not _number(stamp) or not now - MAX_COMMAND_AGE <= stamp <= now + MAX_FUTURE_SKEW
                or not isinstance(text, str) or len(text) > 160):
            return None
        match = re.fullmatch(r'/([a-z]+)(?:@([A-Za-z0-9_]{5,32}))?', text.strip())
        if not match:
            return None
        command, mention = match.groups()
        if mention and (self.bot_username is None or mention.casefold() != self.bot_username.casefold()):
            return None
        return (command if command in COMMANDS else 'help', stamp)

    def _analytics(self, now):
        from .signal_receipts import source_key
        from .telegram_analytics import VERSION
        base = self.folder / 'telegram_analytics'
        value, status = _read(base / 'metrics.json'), _read(base / 'status.json')
        if value is None or status is None or status.get('state') not in ('ready', 'empty'):
            return None
        try:
            path = self.folder / 'analysis.sqlite3'
            key = source_key(path)
            asof, stamp = value.get('as_of'), status.get('evaluated_at')
            coverage = value.get('coverage')
            if (value.get('version') != VERSION or status.get('version') != VERSION
                    or value.get('source_key') != key or status.get('source_key') != key
                    or value.get('source_identity') != _source_identity(path)
                    or value.get('source_scope') != 'acknowledged_SENT_message_forecasts_not_shadow_or_account_trades'
                    or value.get('account_profit') is not False
                    or not _number(now) or not all(_number(v) and 0 <= now-v <= 90 for v in (asof, stamp))
                    or not math.isclose(asof, stamp, rel_tol=0, abs_tol=1e-6)
                    or not isinstance(coverage, dict) or type(coverage.get('mature_pending')) is not int
                    or coverage['mature_pending'] != 0):
                return None
            return value
        except (OSError, ValueError, TypeError, KeyError):
            return None

    def _strategy_metrics(self, now):
        from .signal_receipts import source_key
        from .strategy_lab import VERSION, PROTOCOL_HASH, STRATEGIES
        base = self.folder / 'strategy_lab'
        value, status = _read(base / 'metrics.json'), _read(base / 'status.json')
        if value is None or status is None or status.get('state') not in ('ready', 'collecting'):
            return None
        try:
            path = self.folder / 'analysis.sqlite3'
            key = source_key(path)
            asof, stamp = value.get('as_of'), status.get('evaluated_at')
            rules = value.get('strategies')
            if (value.get('version') != VERSION or status.get('version') != VERSION
                    or value.get('protocol_hash') != PROTOCOL_HASH
                    or status.get('protocol_hash') != PROTOCOL_HASH
                    or value.get('source_key') != key or status.get('source_key') != key
                    or value.get('source_identity') != _source_identity(path)
                    or status.get('source_identity', value['source_identity']) != value['source_identity']
                    or value.get('account_profit') is not False
                    or not _number(now) or not all(_number(v) and 0 <= now-v <= 120 for v in (asof, stamp))
                    or asof > stamp+1e-6 or not isinstance(rules, dict) or set(rules) != set(STRATEGIES)
                    or any(not isinstance(row, dict) for row in rules.values())):
                return None
            return value
        except (OSError, ValueError, TypeError, KeyError, OverflowError):
            return None

    def _stats(self, now):
        return self._stats_text(self._analytics(now))

    def _stats_text(self, metrics):
        if metrics is None:
            return 'Статистика доставленных Telegram-сигналов пока недоступна, неполна или устарела. PAPER-прогнозы в неё не включаются.'
        windows = metrics.get('windows', {})
        row = windows.get('24h', {}) if isinstance(windows, dict) else {}
        if not isinstance(row, dict):
            row = {}
        latency = row.get('latency', metrics.get('latency', {}))
        if not isinstance(latency, dict):
            latency = {}
        lines = ['Telegram: подтверждённые отправки, последние 24 часа.',
                 f"Исходы: {_count(row.get('n'))}; WIN {_count(row.get('wins'))} / LOSS {_count(row.get('losses'))} / TIE {_count(row.get('ties'))}.",
                 f"Ожидают: {_count(row.get('pending'))}; отклонены: {_count(row.get('rejected'))}.",
                 f"EV на единицу ставки: {_fmt(row.get('unit_ev'))}; PF: {_fmt(row.get('profit_factor'))}.",
                 f"Условная просадка: {_fmt(row.get('max_drawdown'))} ед. ставки.",
                 f"Формирование → ACK Telegram: p50 {_fmt(latency.get('p50'), 2)} с; p95 {_fmt(latency.get('p95'), 2)} с."]
        for key in ('20', '100'):
            sample = windows.get(key, {}) if isinstance(windows, dict) else {}
            if isinstance(sample, dict):
                lines.append(f"Последние {key}: {_count(sample.get('n'))} исходов, {_count(sample.get('wins'))} WIN; EV {_fmt(sample.get('unit_ev'))}.")
        lines.append('Это условный результат прогнозов, не прибыль счёта. ACK не доказывает получение на телефоне.')
        from .health import message_inventory,message_lines
        service=metrics.get('service_dispatch_24h')
        service=(service.get('acknowledged') if isinstance(service,dict) and
                 service.get('scope')=='notice_dispatch_all_sources_not_attributed_to_this_analysis' else None)
        lines.extend(message_lines(message_inventory(metrics),service if type(service) is int and service>=0 else None))
        return '\n'.join(lines)

    def _report(self, now):
        metrics = self._analytics(now)
        lines = [self._stats_text(metrics), '', 'Автопаузы доставленных сигналов:']
        guards = metrics.get('guards') if metrics is not None else None
        if (not isinstance(guards, list) or len(guards) > 1000 or
                any(not isinstance(g, dict) or type(g.get('paused')) is not bool for g in guards)):
            lines.append('Состояние недоступно или неполно; /resume не снимает автостоп.')
        else:
            paused = [g for g in guards[:1000] if isinstance(g, dict) and g.get('paused') is True]
            reasons = {'DELIVERED_DATA_QUALITY_UNRESOLVED', 'DELIVERED_ROLLING_NEGATIVE_EV',
                       'DELIVERED_ROLLING_DRAWDOWN'}
            for item in paused[:3]:
                asset = item.get('asset')
                asset = asset if isinstance(asset, str) and re.fullmatch(r'[A-Za-z0-9_*]{1,32}', asset) else 'UNKNOWN_ASSET'
                version = _safe_code(item.get('model_version'), 'UNKNOWN_VERSION')
                reason = item.get('reason')
                reason = reason if isinstance(reason, str) and reason in reasons else 'DELIVERED_AUTO_PAUSE_ACTIVE'
                lines.append(f'{asset} · {version}: {reason}.')
            if len(paused) > 3:
                lines.append(f'Ещё активных пауз: {len(paused)-3}.')
            if not paused:
                lines.append('В завершённом срезе активных автопауз нет; остальные проверки допуска продолжают действовать.')
        lines += ['', 'Пять стратегий — отдельный PAPER-эксперимент, окно 7 дней:']
        laboratory = self._strategy_metrics(now)
        if laboratory is None:
            lines.append('Текущая проверенная сводка стратегий недоступна, неполна или устарела.')
        else:
            lines.append('Формат: одинаковые записанные возможности, условная ставка 1; не результат счёта.')
            labels = (('sma3_10', 'SMA 3/10'), ('ema5_20', 'EMA 5/20'),
                      ('donchian20', 'Donchian 20'), ('rsi14', 'RSI 14'), ('momentum5', 'Momentum 5'))
            for key, label in labels:
                row = laboratory['strategies'][key]
                trades, opportunities = row.get('n_trades'), row.get('n_opportunities')
                ev = row.get('unit_ev') if type(trades) is int and trades > 0 else None
                opportunity_ev = row.get('opportunity_unit_ev') if type(opportunities) is int and opportunities > 0 else None
                lines.append(f"{label}: возможности {_count(opportunities)}, прогнозы {_count(trades)}; "
                    f"EV/прогноз {_fmt(ev)}, EV/возможность {_fmt(opportunity_ev)}, "
                    f"просадка {_fmt(row.get('max_drawdown_units_by_due'))} ед.")
            lines.append('Пропуски — 0 на возможность, не выигрыш. Победитель автоматически не выбирается.')
        lines += ['Полные локальные отчёты: telegram_analytics/report.md; strategy_lab/report.md.',
                  'Графики на ПК: operations/signals.html.']
        text = '\n'.join(lines)
        return text if len(text) <= 3000 else text[:2975] + '\n… Отчёт сокращён.'

    def _pairs(self, now):
        metrics = self._analytics(now)
        groups = metrics.get('pair_hours', []) if metrics else []
        if not isinstance(groups, list):
            groups = []
        groups = [g for g in groups if isinstance(g, dict)
                  and isinstance(g.get('asset'), str) and re.fullmatch(r'[A-Za-z0-9_/. -]{1,32}', g['asset'])
                  and type(g.get('utc_hour')) is int and 0 <= g['utc_hour'] <= 23
                  and type(g.get('n')) is int and g['n'] >= 0]
        groups.sort(key=lambda g: (-g['n'], g['asset'], g['utc_hour']))
        if not groups:
            return 'Описательная статистика доставленных сигналов по парам и часам UTC пока недоступна.'
        lines = ['Пары × час UTC. Сортировка по размеру выборки, не по доходности.']
        for row in groups[:8]:
            lines.append(f"{row['asset']} · {row['utc_hour']:02d}:00 UTC · n={row['n']} · EV {_fmt(row.get('unit_ev'))}")
        lines.append('Это прошлые результаты; автоматический выбор лучших групп не выполняется.')
        return '\n'.join(lines)

    def _selection_summary(self, now):
        from .health import count, fresh, moment, obj
        from .signal_receipts import source_key
        value = _read(self.state / 'selection_status.json') or {}
        data = obj(value.get('candidate_admission'))
        tested, passed, rejected = (count(data.get(k)) for k in ('candidates_tested','admitted','rejected'))
        if (value.get('source_key') != source_key(self.folder/'analysis.sqlite3')
                or not fresh(moment(value.get('at_utc')), now) or not fresh(data.get('as_of'),now)
                or data.get('reason_codes') or None in (tested,passed,rejected) or passed+rejected != tested):
            return 'Нет свежего среза отбора новых серий.'
        text = f'Новые серии. Рассмотрено {tested}, прошли первый отбор {passed}.'
        ev = count(obj(data.get('reason_counts')).get('ADMISSION_NON_POSITIVE_ADJUSTED_EV'))
        if ev and ev <= rejected:
            text += f' Из-за неположительной нижней оценки EV отклонено {ev}.'
        return text

    def _reply(self, command, now):
        if command in ('help', 'start'):
            return HELP
        if command == 'pause':
            return 'Отправка сигналов поставлена на ручную паузу. Сбор данных и обучение продолжаются.'
        if command == 'resume':
            return 'Ручная пауза снята. Сигналы появятся только после всех проверок допуска. Автостоп и торговые ограничения сохранены; торговля не включалась.'
        if command == 'stats':
            return self._stats(now)
        if command == 'pairs':
            return self._pairs(now)
        if command == 'report':
            return self._report(now)
        if command == 'errors':
            data = _read(self.folder / 'operations' / 'status.json')
            if data is None or not isinstance(data.get('issues'), list):
                return 'Сводка кодов ошибок пока недоступна.'
            lines = ['Коды последней локальной проверки:']
            for issue in data['issues'][:6]:
                if isinstance(issue, dict):
                    lines.append(_safe_code(issue.get('service')) + ': ' + _safe_code(issue.get('code')) + ' / ' + _safe_code(issue.get('reason')))
            return '\n'.join(lines) if len(lines) > 1 else 'В последней локальной сводке активных ошибок нет.'
        quote = _read(self.folder / 'status.json') or {}
        learning = _read(self.folder / 'learning' / 'status.json') or {}
        archive = _read(self.folder / 'archive_audit' / 'status.json') or {}
        stamp = _stamp(quote.get('at_utc'))
        age = now - stamp if stamp is not None else None
        state = _safe_code(quote.get('state'), 'unknown')
        pause = read_manual_pause(self.root, now)
        from .execution_status import snapshot as execution_snapshot
        execution=execution_snapshot(self.root,now)
        return '\n'.join(['SignalDesk: сбор и аналитика; заявки сборщика выключены.',
            'Отдельный DEMO-исполнитель: '+_safe_code(execution.get('state'))+' / '+_safe_code(execution.get('reason'))+'.',
            f"Котировки: {state}; свежих {_count(quote.get('fresh_assets'))} / {_count(quote.get('available'))}; возраст статуса {_fmt(age, 1)} с.",
            f"Ручная пауза сигналов: {'да' if pause['paused'] else 'нет'}.",
            f"Обучение: {_count(learning.get('successful_fits'))} циклов.",
            f"Архив: {_count(archive.get('processed_frozen'))} / {_count(archive.get('frozen_total'))}.",
            self._selection_summary(now)])

    def _apply(self, update_id, command, message_at, now):
        if command not in ('pause', 'resume'):
            return None
        current = read_manual_pause(self.root, now)
        if command == 'resume' and (not current['valid'] or not now - MAX_COMMAND_AGE <= message_at <= now + MAX_FUTURE_SKEW):
            return 'CONTROL_RESUME_WITHHELD'
        # An older recovered intent must never undo a newer owner action.
        existing = current.get('update_id')
        if _positive_id(existing) and existing >= update_id:
            return 'CONTROL_SUPERSEDED' if existing > update_id else None
        atomic_json(self.state / 'control.json', dict(version=1, notifications_paused=command == 'pause',
                    changed_at=now, update_id=update_id))
        return None

    def _finish(self, row, now):
        update_id, command, message_at, state, reply = row
        if state == 'CLAIMED':
            code = self._apply(update_id, command, message_at, now)
            reply = ('Команда не применилась: ' + code + '. Защитные проверки сохранены.') if code else self._reply(command, now)
            with self.db:
                self.db.execute("UPDATE commands SET state='READY',reply=?,error_code=? WHERE update_id=? AND state='CLAIMED'", (reply[:3000], code, update_id))
        elif state == 'READY':
            # HTTP never began, but an interrupted read-only response may have
            # become stale.  Regenerate its facts; never replay a manual action.
            if command not in ('pause', 'resume'):
                reply = self._reply(command, now)
            else:
                current = read_manual_pause(self.root, now)
                if _positive_id(current.get('update_id')) and current['update_id'] > update_id:
                    reply = 'Эта команда уже заменена более новой. Ручная пауза сейчас: ' + ('да.' if current['paused'] else 'нет.')
            with self.db:
                self.db.execute("UPDATE commands SET reply=? WHERE update_id=? AND state='READY'", (reply[:3000], update_id))
        # Only READY has proof that HTTP has not begun.  The intent is committed
        # before invoking the transport, including before a potentially lost ACK.
        with self.db:
            claim = self.db.execute("UPDATE commands SET state='SENDING' WHERE update_id=? AND state='READY'", (update_id,))
        if not claim.rowcount:
            return False
        try:
            response = self.client.call('sendMessage', dict(chat_id=self.owner_id, text=reply[:3000],
                allow_paid_broadcast=False, link_preview_options=dict(is_disabled=True)))
            if not isinstance(response, dict) or not _positive_id(response.get('message_id')):
                code, state, message_id = 'CONTROL_REPLY_ACK_INVALID', 'UNKNOWN', None
            else:
                code, state, message_id = None, 'SENT', response['message_id']
        except Exception as error:
            code = _safe_code(getattr(error, 'code', None), 'CONTROL_REPLY_UNAVAILABLE')
            state = 'UNKNOWN' if getattr(error, 'uncertain', True) else 'REJECTED'
            message_id = None
        with self.db:
            self.db.execute('UPDATE commands SET state=?,message_id=?,error_code=? WHERE update_id=?', (state, message_id, code, update_id))
        return state == 'SENT'

    def poll(self):
        now = self.clock()
        if not _number(now) or now <= 0:
            raise ValueError('Finite positive control clock required')
        if (self.state / STOP).exists():
            return self._status('stopped')
        previous = self._meta('last_clock', now)
        if not _number(previous) or now < previous - MAX_FUTURE_SKEW:
            return self._status('unavailable', code='CONTROL_CLOCK_ROLLBACK')
        with self.db:
            self._set_meta('last_clock', max(previous, now))
        if not self.webhook_checked:
            webhook = self.client.call('getWebhookInfo', {})
            if not isinstance(webhook, dict) or not isinstance(webhook.get('url'), str):
                return self._status('unavailable', code='CONTROL_WEBHOOK_STATUS_INVALID')
            if webhook['url']:
                return self._status('unavailable', code='CONTROL_EXISTING_WEBHOOK')
            self.webhook_checked = True
        replies = processed = 0
        pending = self.db.execute("SELECT update_id,command,message_at,state,reply FROM commands WHERE state IN ('CLAIMED','READY') ORDER BY update_id LIMIT 3").fetchall()
        for row in pending:
            replies += int(self._finish(row, self.clock()))
        attempts = len(pending)
        if len(pending) >= 3:
            return self._status('ready', processed=0, replies=replies)
        offset = self._meta('next_offset', 0)
        updates = self.client.call('getUpdates', dict(offset=offset, timeout=0, limit=20,
                                                     allowed_updates=['message']))
        if (not isinstance(updates, list) or len(updates) > 20
                or any(not isinstance(u, dict) or not _positive_id(u.get('update_id')) for u in updates)):
            return self._status('unavailable', code='CONTROL_UPDATES_INVALID', replies=replies)
        seen = set()
        for update in sorted(updates, key=lambda u: u['update_id']):
            update_id = update['update_id']
            if update_id in seen or update_id < offset:
                continue
            seen.add(update_id)
            if (self.state / STOP).exists():
                break
            current = self.clock()
            if not _number(current) or current < now - MAX_FUTURE_SKEW:
                return self._status('unavailable', code='CONTROL_CLOCK_ROLLBACK', processed=processed, replies=replies)
            owned = self._owned_command(update, current)
            if owned and attempts >= 3:
                break
            with self.db:
                if owned:
                    command, message_at = owned
                    self.db.execute('INSERT OR IGNORE INTO commands VALUES (?,?,?,?,?,NULL,NULL,NULL)',
                                    (update_id, command, message_at, current, 'CLAIMED'))
                # Unauthorised updates advance only the administrative inbox
                # cursor; no text, sender or control action is recorded/replied.
                self._advance(update_id)
            processed += 1
            if owned:
                attempts += 1
                row = self.db.execute('SELECT update_id,command,message_at,state,reply FROM commands WHERE update_id=?', (update_id,)).fetchone()
                replies += int(self._finish(row, current))
        return self._status('ready', processed=processed, replies=replies)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--folder', type=Path, required=True)
    parser.add_argument('--root', type=Path)
    parser.add_argument('--deadline', type=float)
    parser.add_argument('--interval', type=float, default=5)
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args(argv)
    from .telegram_setup import load_config, load_token
    from .telegram_notify import TelegramClient
    from .data_paths import data_folder
    # Runtime output follows DataRoot.  On Linux the existing pairing config is
    # separately kept in XDG_CONFIG_HOME, just as in telegram_notify's launcher.
    root = Path(args.root or data_folder()).resolve()
    try:
        state = _control_storage(args.folder, root)
    except (OSError, ValueError):
        return 1
    state.mkdir(parents=True, exist_ok=True)
    try:
        _control_storage(args.folder, root)
    except (OSError, ValueError):
        return 1
    deadline = args.deadline if args.deadline is not None else time.time() + 43200
    if (not _number(deadline) or not 0 < deadline <= time.time() + 86400 or not _number(args.interval)
            or not .2 <= args.interval <= 60):
        parser.error('Finite deadline and interval 0.2..60 required')
    lock = InstanceLock(state / 'control.lock')
    if not lock.acquire():
        return 0
    worker = None
    transport = None
    try:
        from .telegram_poll import PollTransport
        transport = PollTransport()
        config = load_config()
        worker = ControlWorker(args.folder, root, TelegramClient(load_token(), timeout=3, opener=transport),
                               config['chat_id'], bot_username=config['bot_username'], bot_id=config['bot_id'])
        worker.poll_transport = transport
        monotonic_deadline = time.monotonic() + min(86400, max(0, deadline - time.time()))
        while time.time() < deadline and time.monotonic() < monotonic_deadline and not (state / STOP).exists():
            try:
                worker.poll()
            except Exception as error:
                worker._status('unavailable', code=_safe_code(getattr(error, 'code', None), 'CONTROL_POLL_UNAVAILABLE'))
            finally:
                # The monitored network drops idle command connections. Never
                # carry a socket across the sleep and never replay a request.
                transport.close()
            if args.once:
                break
            until = min(monotonic_deadline, time.monotonic() + args.interval)
            while time.time() < deadline and time.monotonic() < until and not (state / STOP).exists():
                time.sleep(min(.2, max(0, until - time.monotonic())))
        worker._status('stopped')
        return 0
    except Exception:
        atomic_json(state / STATUS, dict(at_utc=datetime.now(timezone.utc).isoformat(),
            state='unavailable', error_code='CONTROL_CONFIG_OR_STORAGE_UNAVAILABLE', trading_enabled=False))
        return 1
    finally:
        if transport is not None:
            transport.close()
        if worker is not None:
            worker.close()
        lock.close()


if __name__ == '__main__':
    raise SystemExit(main())
