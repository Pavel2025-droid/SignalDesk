"""Offline, read-only reporting of the overnight DEMO research ledger.

This module deliberately imports neither the collector nor the staking engine.
It opens existing databases with SQLite URI ``mode=ro`` and ``query_only=ON``.
The report never reconciles orders, evaluates predictions, or changes a ledger.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import statistics
import sys
import tempfile
import time


MOSCOW = timezone(timedelta(hours=3))
PAIRS = ('EURUSD', 'GBPUSD', 'USDJPY', 'EURUSD_otc', 'GBPUSD_otc', 'USDJPY_otc')
ORDER_STATES = frozenset(('CLOSED', 'UNKNOWN', 'INTENT', 'OPEN', 'REJECTED'))
EVENTS = {
    'DEMO_ORDER_SENT': 'Отправлена демозаявка',
    'DEMO_OUTCOME_UNKNOWN': 'Исход демозаявки неизвестен',
    'UNATTRIBUTED_ORDER_REJECTION': 'Отказ без однозначной привязки к заявке',
    'NON_DEMO_ACK_REJECTED': 'Отклонено подтверждение не DEMO',
    'DEMO_ACK_ID_MISMATCH': 'Несовпадение привязки подтверждения',
    'DEMO_ACK_MISMATCH': 'Несовпадение параметров подтверждения',
    'CLOSE_WITHOUT_PROFIT': 'Закрытие без серверного результата',
    'NON_DEMO_BALANCE_REJECTED': 'Отклонён баланс не DEMO',
    'AUTH_REQUIRED': 'Требуется авторизация',
    'SESSION_TimeoutError': 'Тайм-аут сеанса',
    'SESSION_TransportError': 'Перерыв потока',
    'SESSION_FrameIdleError': 'Нет новых кадров соединения',
    'SESSION_QuoteIdleError': 'Нет свежих котировок',
    'SESSION_SocketEofError': 'Соединение завершено без кадра',
    'SESSION_WebSocketConnectionClosedException': 'Соединение закрыто',
    'SESSION_WebSocketTimeoutException': 'Тайм-аут соединения',
    'SESSION_ProtocolError': 'Ошибка протокола',
    'SESSION_OSError': 'Ошибка ввода-вывода',
    'SESSION_ConnectionResetError': 'Соединение сброшено',
    'SESSION_ConnectionAbortedError': 'Соединение прервано',
    'SESSION_ConnectionRefusedError': 'Соединение отклонено',
    'SESSION_SSLError': 'Ошибка защищённого соединения',
}
STATES = {
    'starting': 'запуск', 'connecting': 'подключение',
    'authenticated': 'авторизация пройдена', 'collecting': 'сбор данных',
    'reconnecting': 'переподключение', 'finished': 'завершён',
    'failed': 'остановлен после сбоев', 'auth_required': 'требуется авторизация',
}


def _number(value):
    return float(value) if type(value) in (int, float) and math.isfinite(value) else None


def _timestamp(value):
    if isinstance(value, datetime):
        return value.replace(tzinfo=value.tzinfo or timezone.utc).timestamp()
    numeric = _number(value)
    if numeric is not None:
        return numeric
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
            return parsed.replace(tzinfo=parsed.tzinfo or timezone.utc).timestamp()
        except (ValueError, OverflowError):
            pass
    return None


def _stamp(value):
    numeric = _timestamp(value)
    if numeric is None:
        return 'н/д'
    try:
        return datetime.fromtimestamp(numeric, MOSCOW).strftime('%d.%m.%Y %H:%M:%S') + ' МСК'
    except (ValueError, OSError, OverflowError):
        return 'н/д'


def _fmt(value, digits=2, signed=False):
    numeric = _number(value)
    if numeric is None:
        return 'н/д'
    return format(numeric, ('+' if signed else '') + '.' + str(digits) + 'f')


def _duration(value):
    numeric = _number(value)
    if numeric is None or numeric < 0:
        return 'н/д'
    seconds = int(numeric)
    return f'{seconds // 3600} ч {(seconds % 3600) // 60} мин {seconds % 60} с'


def _asset(value):
    return value if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9_./-]{1,40}', value) else 'неизвестный актив'


def _market(asset):
    return 'OTC' if str(asset).lower().endswith('_otc') else 'обычные'


def _columns(db, table):
    # Names passed here are fixed local constants, never input text.
    return {row[1] for row in db.execute('PRAGMA table_info(' + table + ')')}


def open_readonly(path):
    """Open an existing database without creating it or applying migrations."""
    db = sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True, timeout=10)
    try:
        db.execute('PRAGMA query_only=ON')
    except Exception:
        db.close()
        raise
    return db


def _coverage(db, columns):
    if not {'asset', 'ts', 'kind'}.issubset(columns):
        return []
    received = 'received' if 'received' in columns else 'NULL'
    metrics=('COUNT(*)','MIN(ts)','MAX(ts)',f'MIN({received})',f'MAX({received})',
             'COUNT(DISTINCT asset)',
             "COUNT(DISTINCT CASE WHEN LOWER(SUBSTR(asset,-4))='_otc' THEN asset END)",
             "COUNT(DISTINCT CASE WHEN LOWER(SUBSTR(asset,-4))!='_otc' THEN asset END)")
    groups=(
        ('history', "kind='history'"), ('stream', "kind='stream'"),
        ('stream_fresh', "kind='stream' AND {r}-ts BETWEEN 0 AND 10".format(r=received)),
        ('stream_late', "kind='stream' AND {r}-ts>10".format(r=received)),
        ('stream_bad_time', "kind='stream' AND ({r} IS NULL OR {r}-ts<0 OR ts IS NULL)".format(r=received)),
    )
    # One pass over quotes, retaining the exact original filters, including
    # missing timestamps. No grouping or sorting of raw quote rows on disk.
    if sqlite3.sqlite_version_info >= (3,30,0):
        agg=','.join(f'{metric} FILTER (WHERE {where})' for _,where in groups for metric in metrics)
        values=db.execute('SELECT '+agg+' FROM quotes').fetchone()
    else:
        values=None
    rows = []
    for i,(name,where) in enumerate(groups):
        if values is None:
            row=db.execute('SELECT '+','.join(metrics)+' FROM quotes WHERE '+where).fetchone()
        else:
            row=values[i*len(metrics):(i+1)*len(metrics)]
        rows.append(dict(zip(('count', 'source_first', 'source_last', 'received_first',
                              'received_last', 'assets', 'otc_assets', 'regular_assets'), row), kind=name))
    return rows


def _order_rows(db, columns, staking_columns):
    if not {'status', 'asset'}.issubset(columns):
        return [], False
    joined = 'request_id' in columns and 'request_id' in staking_columns
    names = ('asset', 'direction', 'amount', 'created', 'horizon', 'status', 'profit', 'closed', 'payout')
    selected = [('o.' + name if name in columns else 'NULL') for name in names]
    selected.append("CASE WHEN s.request_id IS NULL THEN 'fixed' ELSE 'progressive' END" if joined else "'unknown'")
    query = 'SELECT ' + ','.join(selected) + ' FROM demo_orders o'
    if joined:
        query += ' LEFT JOIN staking_orders s ON s.request_id=o.request_id'
    query += ' ORDER BY ' + ('o.created' if 'created' in columns else 'o.asset')
    result = []
    for raw in db.execute(query):
        row = dict(zip(names + ('staking_mode',), raw))
        row['asset'] = _asset(row['asset'])
        row['market'] = _market(row['asset'])
        row['direction'] = {'call': 'вверх', 'put': 'вниз'}.get(row['direction'], 'н/д')
        row['status'] = row['status'] if row['status'] in ORDER_STATES else 'OTHER'
        for key in ('amount', 'created', 'horizon', 'profit', 'closed', 'payout'):
            row[key] = _number(row[key])
        result.append(row)
    return result, joined


def _order_summary(rows):
    # Only CLOSED rows with a finite server result contribute to net or W/L/T.
    closed = [row for row in rows if row['status'] == 'CLOSED']
    profits = [row['profit'] for row in closed if row['profit'] is not None]
    return {'closed': len(closed), 'wins': sum(value > 0 for value in profits),
            'losses': sum(value < 0 for value in profits),
            'ties': sum(value == 0 for value in profits),
            'missing_profit': len(closed) - len(profits),
            'net': math.fsum(profits) if profits else None}


def _staking_profile(db, columns):
    """Read the active profile without initializing or migrating staking state.

    Existing pre-base_stake state belongs to the legacy base-10 profile. An
    absent state is fixed mode, not evidence that a progression was selected.
    """
    result = {'mode': 'fixed', 'base_stake': None, 'steps': [], 'step': None,
              'next_stake': None, 'blocked': None, 'legacy_schema': False}
    if not columns:
        return result
    if not {'id', 'step', 'blocked'}.issubset(columns):
        result['mode'] = 'unknown'
        return result
    base_column = 'base_stake' if 'base_stake' in columns else '10'
    row = db.execute('SELECT step,blocked,' + base_column + ' FROM staking_state WHERE id=1').fetchone()
    if row is None:
        return result
    step, blocked, base = row
    if type(step) is not int or not 0 <= step <= 3 or type(base) is not int or base not in (1, 10) or blocked not in (0, 1):
        result['mode'] = 'unknown'
        return result
    steps = [base * 3 ** power for power in range(4)]
    return {'mode': 'progressive', 'base_stake': base, 'steps': steps,
            'step': step + 1, 'next_stake': None if blocked else steps[step],
            'blocked': bool(blocked), 'legacy_schema': 'base_stake' not in columns}


def _predictions(db, columns):
    result = {market: dict.fromkeys(('WIN', 'LOSS', 'TIE', 'VOID', 'PENDING', 'OTHER'), 0)
              for market in ('OTC', 'обычные')}
    missing = Counter()
    if not {'asset', 'status', 'outcome'}.issubset(columns):
        return result, missing
    for asset, state, outcome, count in db.execute(
            'SELECT asset,status,outcome,COUNT(*) FROM predictions GROUP BY asset,status,outcome'):
        market = _market(asset)
        label = outcome if state == 'CLOSED' and outcome in ('WIN', 'LOSS', 'TIE') else (
            state if state in ('VOID', 'PENDING') else 'OTHER')
        result[market][label] += count
        if state == 'VOID' and outcome == 'MISSING_QUOTE':
            missing[market] += count
    return result, missing


def _stream_metrics(db, columns, now):
    """Rebuild bars from stream quotes; never use mixed collector ``bars``.

    A complete minute has at least two quotes, covers seconds <=10 and >=50,
    has ended at report time, and every quote has 0 <= received-ts <= 10 sec.
    Thus late backlog packets cannot become fresh forward observations.
    """
    raw_bars = {asset: {} for asset in PAIRS}
    if {'asset', 'ts', 'price', 'kind', 'received'}.issubset(columns):
        query = '''SELECT asset,ts,price,received FROM quotes
            WHERE kind='stream' AND asset IN (?,?,?,?,?,?) AND ts<=?
            ORDER BY asset,ts'''
        for asset, ts, price, received in db.execute(query, PAIRS + (now,)):
            ts = _number(ts)
            if ts is None:
                continue
            minute = int(ts // 60) * 60
            if minute + 60 > now:
                continue
            price, received = _number(price), _number(received)
            good = price is not None and price > 0 and received is not None and 0 <= received - ts <= 10
            bar = raw_bars[asset].get(minute)
            if bar is None:
                raw_bars[asset][minute] = {'minute': minute, 'first': ts, 'last': ts,
                    'o': price, 'c': price, 'h': price, 'l': price, 'n': 1, 'good': good}
            else:
                bar['last'], bar['c'] = ts, price
                bar['n'] += 1
                bar['good'] = bar['good'] and good
                if price is not None:
                    bar['h'] = price if bar['h'] is None else max(bar['h'], price)
                    bar['l'] = price if bar['l'] is None else min(bar['l'], price)
    results = []
    for asset in PAIRS:
        raw = raw_bars[asset]
        complete = [bar for minute, bar in sorted(raw.items())
                    if bar['good'] and bar['n'] >= 2 and bar['first'] <= minute + 10
                    and bar['last'] >= minute + 50]
        expected = (max(raw) - min(raw)) // 60 + 1 if raw else 0
        gaps = [(b['minute'] - a['minute']) // 60 - 1
                for a, b in zip(complete, complete[1:]) if b['minute'] - a['minute'] > 60]
        returns = [math.log(b['c'] / a['c']) for a, b in zip(complete, complete[1:])
                   if b['minute'] - a['minute'] == 60]
        change = (100 * (complete[-1]['c'] / complete[0]['o'] - 1)) if complete else None
        results.append({'asset': asset, 'market': _market(asset), 'raw_minutes': len(raw),
            'complete_minutes': len(complete), 'expected_minutes': expected,
            'rejected_minutes': len(raw) - len(complete),
            'coverage_pct': 100 * len(complete) / expected if expected else None,
            'first_minute': complete[0]['minute'] if complete else None,
            'last_minute': complete[-1]['minute'] if complete else None,
            'change_pct': change,
            'direction': ('рост' if change > 0 else 'снижение' if change < 0 else 'без изменения')
                         if change is not None else 'н/д',
            'median_range_pct': statistics.median(100 * (b['h'] - b['l']) / b['o'] for b in complete)
                                if complete else None,
            'rms_log_return_pct': 100 * math.sqrt(math.fsum(r * r for r in returns) / len(returns))
                                  if returns else None,
            'return_pairs': len(returns), 'gap_count': len(gaps),
            'missing_minutes_between_complete': sum(gaps), 'longest_gap_minutes': max(gaps) if gaps else 0})
    return results


def build_stats(db, now=None, status=None):
    """Return safe report data using SELECTs only on an already read-only db."""
    now = time.time() if now is None else _timestamp(now)
    if now is None:
        raise ValueError('Invalid report timestamp')
    status = status if isinstance(status, dict) else {}
    schema = {name: _columns(db, name) for name in
              ('quotes', 'demo_orders', 'predictions', 'staking_orders', 'staking_state', 'events')}
    orders, staking_joined = _order_rows(db, schema['demo_orders'], schema['staking_orders'])
    predictions, missing_quotes = _predictions(db, schema['predictions'])
    events, suppressed = [], 0
    if {'ts', 'code'}.issubset(schema['events']):
        for code, count, first, last in db.execute(
                'SELECT code,COUNT(*),MIN(ts),MAX(ts) FROM events GROUP BY code ORDER BY MIN(ts)'):
            if code in EVENTS:
                events.append({'code': code, 'description': EVENTS[code], 'count': count,
                               'first': _number(first), 'last': _number(last)})
            else:
                suppressed += count
    balance = _number(status.get('demo_balance'))
    verified = status.get('demo_balance_verified') is True and balance is not None and balance >= 0
    return {'as_of': now, 'coverage': _coverage(db, schema['quotes']), 'orders': orders,
            'order_summary': _order_summary(orders), 'staking_joined': staking_joined,
            'staking_profile': _staking_profile(db, schema['staking_state']),
            'predictions': predictions, 'missing_quotes': dict(missing_quotes),
            'pairs': _stream_metrics(db, schema['quotes'], now), 'events': events,
            'suppressed_events': suppressed,
            'missing_tables': [name for name in ('quotes', 'demo_orders', 'predictions', 'events') if not schema[name]],
            'status': {'present': bool(status), 'at': _timestamp(status.get('at_utc')),
                'state': STATES.get(status.get('state'), 'н/д') if isinstance(status.get('state'), str) else 'н/д',
                'halted': status.get('trading_halted') if type(status.get('trading_halted')) is bool else None,
                'balance': balance if verified else None, 'balance_verified': verified,
                'deadline': _timestamp(status.get('deadline_utc')),
                'max_orders': _number(status.get('max_orders'))}}


def _table(lines, headers, rows):
    lines.extend(('', '| ' + ' | '.join(headers) + ' |', '|' + '|'.join('---' for _ in headers) + '|'))
    lines.extend('| ' + ' | '.join(str(cell) for cell in row) + ' |' for row in rows)


def _render_report(stats):
    now, status = stats['as_of'], stats['status']
    lines = ['# Ночной отчёт SignalDesk — Pocket Option DEMO', '',
             'Срез отчёта (as of): ' + _stamp(now) + '.',
             'Все даты ниже — МСК (UTC+03:00). Это отчёт о сохранённых данных; он не возобновляет сбор или сделки.', '',
             '## Периоды, остановка и свежесть', '',
             'Период источника — сохранённый ts после поправки времени; период получения — received на компьютере. '
             'received отмечается при записи буфера в Research.add, а не при каждом socket.recv: '
             'лаг приблизительно измеряет путь от источника до записи и включает буферизацию или приостановку. '
             'Размах между первой и последней записью не означает непрерывную работу в течение всей ночи.']
    labels = {'history': 'history: загруженная история', 'stream': 'stream: все записи',
              'stream_fresh': 'stream: свежие (лаг 0–10 с)', 'stream_late': 'stream: поздние (лаг >10 с)',
              'stream_bad_time': 'stream: некорректное/неизвестное время получения'}
    _table(lines, ('Данные', 'Записей', 'Активов OTC / обычных', 'Источник: начало → конец',
                   'Получение: начало → конец', 'Размах источника'),
           ((labels[row['kind']], row['count'], f"{row['otc_assets']} / {row['regular_assets']}",
             _stamp(row['source_first']) + ' → ' + _stamp(row['source_last']),
             _stamp(row['received_first']) + ' → ' + _stamp(row['received_last']),
             _duration(row['source_last'] - row['source_first']) if row['source_first'] is not None and row['source_last'] is not None else 'н/д')
            for row in stats['coverage']))
    coverage = {row['kind']: row for row in stats['coverage']}
    for kind, label in (('stream', 'Последний stream (включая поздние пакеты)'),
                        ('stream_fresh', 'Последний своевременно полученный stream')):
        row = coverage.get(kind, {})
        last = row.get('source_last')
        age = now - last if last is not None else None
        lines.append(f'- {label}: {_stamp(last)}; возраст по источнику: {_duration(age)}.')
    row = coverage.get('stream', {})
    last_received = row.get('received_last')
    lines.append(f'- Последнее получение stream: {_stamp(last_received)}; возраст получения: '
                 f'{_duration(now - last_received if last_received is not None else None)}. '
                 'Позднее получение старой цены не подтверждает свежесть рынка.')
    lines.extend(('', f"Сохранённое состояние: **{status['state']}**, отметка status.json: {_stamp(status['at'])}. "
                  'Это последняя сохранённая отметка, а не проверка текущего процесса.',
                  'Отправка заявок остановлена по статусу: ' +
                  ('да' if status['halted'] is True else 'нет' if status['halted'] is False else 'н/д') + '.',
                  f"Исходный дедлайн из статуса: {_stamp(status['deadline'])}. "
                  f"Исходный лимит заявок: {_fmt(status['max_orders'], 0)}; предельный разрешённый лимит — 100. "
                  'Отчёт не меняет дедлайн и лимиты; неизвестный исход не освобождает заявку из лимита.'))
    if not status['present']:
        lines.append('status.json отсутствует или непригоден: состояние, дедлайн и баланс — н/д.')
    if stats['missing_tables']:
        lines.append('Отсутствуют таблицы: ' + ', '.join(stats['missing_tables']) + '; соответствующие результаты — н/д.')

    lines.extend(('', '## Подтверждённые демосделки CLOSED', '',
        'Прибыль — только сохранённый серверный profit у CLOSED. Положительный profit означает WIN, '
        'отрицательный — LOSS, нулевой — TIE. CLOSED без численного profit не превращается в ноль. '
        'Ставки и результат выражены в виртуальных единицах демосчёта; валюта счёта в базе не установлена.'))
    summary = stats['order_summary']
    lines.append(f"Закрыто: {summary['closed']}; WIN: {summary['wins']}; LOSS: {summary['losses']}; "
                 f"TIE: {summary['ties']}; без profit: {summary['missing_profit']}. "
                 f"Подтверждённый subtotal CLOSED: **{_fmt(summary['net'], signed=True)}**.")
    closed = [row for row in stats['orders'] if row['status'] == 'CLOSED']
    modes = {'progressive': 'прогрессия', 'fixed': 'фиксированная', 'unknown': 'н/д'}
    _table(lines, ('Вход', 'Подтверждение закрытия получено', 'Актив', 'Направление', 'Ставка', 'Экспирация, с',
                   'Выплата при входе', 'Серверный profit', 'Режим ставки'),
           ((_stamp(row['created']), _stamp(row['closed']), row['asset'], row['direction'],
             _fmt(row['amount']), _fmt(row['horizon'], 0),
             (_fmt(row['payout']) + '%') if row['payout'] is not None else 'н/д',
             _fmt(row['profit'], signed=True), modes[row['staking_mode']]) for row in closed))
    if not closed:
        lines.append('Подтверждённых закрытых демосделок нет.')
    lines.extend(('', 'Экспирация — сохранённый горизонт заявки в секундах. Поле closed — локальное время обработки '
                  'подтверждения закрытия на компьютере, а не серверное время экспирации; profit получен от сервера.', '',
                  '### Разбивка CLOSED по ставке, рынку и режиму'))
    groups = [('Все CLOSED', closed)]
    groups += [('Ставка ' + _fmt(amount), [r for r in closed if r['amount'] == amount])
               for amount in sorted({r['amount'] for r in closed if r['amount'] is not None})]
    groups += [(market, [r for r in closed if r['market'] == market]) for market in ('OTC', 'обычные')]
    groups += [(modes[mode], [r for r in closed if r['staking_mode'] == mode])
               for mode in ('progressive', 'fixed', 'unknown') if any(r['staking_mode'] == mode for r in closed)]
    _table(lines, ('Группа', 'CLOSED', 'WIN', 'LOSS', 'TIE', 'Без profit', 'Net CLOSED'),
           ((name, s['closed'], s['wins'], s['losses'], s['ties'], s['missing_profit'], _fmt(s['net'], signed=True))
            for name, rows in groups for s in (_order_summary(rows),)))
    lines.append('Группы перекрываются; строки разных разрезов не складываются между собой.')
    lines.append('Режим установлен по LEFT JOIN с staking_orders: наличие записи — прогрессия; отсутствие — фиксированная ставка.'
                 if stats['staking_joined'] else
                 'Таблица привязки staking_orders отсутствует или несовместима: режим отдельной заявки — н/д; по сумме ставки он не угадывается.')
    profile = stats['staking_profile']
    if profile['mode'] == 'progressive':
        profile_label = ' → '.join(str(stake) for stake in profile['steps'])
        lines.append(f"Активный сохранённый профиль прогрессии: **{profile_label}**; "
                     f"шаг **{profile['step']}/4**; следующая ставка по сохранённому шагу: "
                     f"{_fmt(profile['next_stake'])}. Блокировка профиля: "
                     + ('да.' if profile['blocked'] else 'нет.'))
        if profile['legacy_schema']:
            lines.append('Сохранённое состояние старой схемы без base_stake относится к унаследованному профилю с базой 10. '
                         'Отчёт читает его без миграции.')
        lines.append('Активный профиль описывает текущее сохранённое состояние, а не профиль каждой исторической сделки; '
                     'прошлые суммы и результаты показаны отдельно. Следующая ставка не означает разрешение новой заявки.')
    elif profile['mode'] == 'fixed':
        lines.append('Активный профиль прогрессии: н/д — сохранённого состояния нет; режим по базе — фиксированная ставка.')
    else:
        lines.append('Активный профиль прогрессии и шаг: н/д — сохранённое состояние несовместимо или некорректно.')
    used_stakes = sorted({r['amount'] for r in closed if r['amount'] is not None})
    lines.append('Фактически применённые ставки CLOSED: ' +
                 (', '.join(_fmt(amount) for amount in used_stakes) if used_stakes else 'н/д') +
                 '. Ветки прогрессии, не представленные подтверждёнными сделками, этой выборкой не проверены; '
                 'локальные тесты логики не заменяют проверку серверного исполнения.')
    lines.extend(('', '## Неподтверждённые и отклонённые заявки', '',
        'UNKNOWN, INTENT и OPEN не доказывают исполнение или отказ. REJECTED учитывается отдельно. '
        'Эти заявки не входят ни в WIN/LOSS/TIE, ни в прибыль CLOSED; их результат не подставляется как 0. '
        'Отказ без однозначной привязки не меняет UNKNOWN на REJECTED.'))
    unresolved = [row for row in stats['orders'] if row['status'] != 'CLOSED']
    counts = Counter(row['status'] for row in unresolved)
    lines.append('Статусы: ' + '; '.join(f'{state}: {counts[state]}' for state in ('UNKNOWN', 'INTENT', 'OPEN', 'REJECTED', 'OTHER')) + '.')
    _table(lines, ('Время заявки', 'Актив', 'Направление', 'Ставка', 'Экспирация, с', 'Статус', 'Режим ставки'),
           ((_stamp(r['created']), r['asset'], r['direction'], _fmt(r['amount']), _fmt(r['horizon'], 0),
             r['status'], modes[r['staking_mode']]) for r in unresolved))
    if not unresolved:
        lines.append('Таких заявок нет.')
    lines.extend(('', '### Баланс', '',
        f"Последний верифицированный DEMO-баланс: {_fmt(status['balance'])}; "
        f"отметка статуса: {_stamp(status['at'])}." if status['balance_verified'] else
        'Последний верифицированный DEMO-баланс: н/д. Последний статус не содержит подтверждённого DEMO-баланса.',
        'Баланс не восстанавливается сложением прибыли или списанием предполагаемой ставки. '
        'При неизвестных исходах текущий баланс и полный финансовый результат не установлены. '
        'Subtotal CLOSED описывает только подтверждённые закрытия и не является балансом.'))

    lines.extend(('', '## Сохранённые forward-прогнозы', '',
        'Здесь только заранее сохранённые исследовательские predictions, отдельно от реальных демозаявок demo_orders. '
        'Результаты прогнозов не считаются исполненными сделками и не объединяются с их P/L. '
        'Использован записанный исход без переоценки или дообучения на этом отчёте. '
        'Исторические данные могли входить в признаки модели; наличие записи само по себе не доказывает строго независимую проверку.'))
    pred_rows = []
    for market, counts in stats['predictions'].items():
        decisive = counts['WIN'] + counts['LOSS']
        total = sum(counts.values())
        accuracy = 100 * counts['WIN'] / decisive if decisive else None
        missing = stats['missing_quotes'].get(market, 0)
        pred_rows.append((market, *(counts[k] for k in ('WIN', 'LOSS', 'TIE', 'VOID', 'PENDING', 'OTHER')),
                          _fmt(accuracy) + '%' if accuracy is not None else 'н/д', decisive,
                          f'{missing}/{total} (' + (_fmt(100 * missing / total) + '%' if total else 'н/д') + ')'))
    _table(lines, ('Рынок', 'WIN', 'LOSS', 'TIE', 'VOID', 'PENDING', 'Другие', 'WIN/(WIN+LOSS)',
                   'Размер выборки W+L', 'MISSING_QUOTE / все прогнозы'), pred_rows)
    lines.append('Точность исключает TIE, VOID и PENDING; рядом показан её знаменатель W+L. '
                 'MISSING_QUOTE — только сохранённый VOID с причиной MISSING_QUOTE; процент считается от всех прогнозов своего рынка. '
                 'Это описательная доля на короткой зависимой выборке, не вероятность будущего успеха.')

    lines.extend(('', '## Валютные пары: только полные минуты stream', '',
        'Свечи пересобраны исключительно из quotes kind=stream; таблица bars и history не используются. '
        'Минута должна завершиться до среза отчёта, содержать n ≥ 2 котировки, min(ts) ≤ начало минуты +10 с '
        'и max(ts) ≥ начало минуты +50 с. Для каждой её котировки требуется 0 ≤ received−ts ≤ 10 с '
        'и положительная конечная цена. Любая поздняя или некорректная запись исключает минуту целиком. '
        'Это фильтр покрытия и своевременного получения, а не гарантия точности брокерской цены.', '',
        'Изменение = (последняя close / первая open − 1) ×100%; направление относится только к этому окну. '
        'Медианный минутный диапазон = median((high−low)/open ×100%). '
        'RMS = sqrt(mean(log(close[t]/close[t−1])²)) ×100% только для соседних полных минут с шагом ровно 60 с; '
        'без годового пересчёта и без соединения цен через пропуски.'))
    _table(lines, ('Пара', 'Полных / минут в окне', 'Покрытие', 'Отклонено минут с данными',
                   'Направление', 'Изменение', 'Медиана диапазона 1 мин', 'RMS 1 мин',
                   'Пар close/close', 'Пауз / пропущенных минут'),
           ((r['asset'], f"{r['complete_minutes']}/{r['expected_minutes']}",
             (_fmt(r['coverage_pct']) + '%') if r['coverage_pct'] is not None else 'н/д',
             r['rejected_minutes'], r['direction'],
             (_fmt(r['change_pct'], 5, True) + '%') if r['change_pct'] is not None else 'н/д',
             (_fmt(r['median_range_pct'], 5) + '%') if r['median_range_pct'] is not None else 'н/д',
             (_fmt(r['rms_log_return_pct'], 5) + '%') if r['rms_log_return_pct'] is not None else 'н/д',
             r['return_pairs'], f"{r['gap_count']} / {r['missing_minutes_between_complete']}") for r in stats['pairs']))
    for row in stats['pairs']:
        lines.append(f"- {row['asset']}: окно полных минут {_stamp(row['first_minute'])} → "
                     f"{_stamp(row['last_minute'] + 60 if row['last_minute'] is not None else None)}; "
                     f"самая длинная пауза между ними — {row['longest_gap_minutes']} мин без полной свечи.")
    lines.append('Покрытие = полные минуты / все минутные позиции между первой и последней завершённой минутой '
                 'с stream-данными этой пары, включая пустые и отклонённые минуты внутри окна. '
                 'Пауза — разрыв >60 с между полными минутами; число пропущенных минут включает отклонённые. '
                 'Без полных свечей метрики — н/д; без соседней пары полных свечей RMS — н/д.')
    lines.extend(('', '## Зафиксированные события', '',
                  'Показаны только заранее разрешённые локальные коды. Тексты ошибок, сообщения сервера и идентификаторы не выводятся.'))
    _table(lines, ('Код', 'Событие', 'Количество', 'Первое', 'Последнее'),
           ((r['code'], r['description'], r['count'], _stamp(r['first']), _stamp(r['last'])) for r in stats['events']))
    lines.append(f"Событий с неизвестным кодом, скрытых из отчёта: {stats['suppressed_events']}.")
    progression_risk = 'Прогрессия меняет размер риска, но не повышает качество направления.'
    if profile['mode'] == 'progressive':
        profile_label = ' → '.join(str(stake) for stake in profile['steps'])
        progression_risk = (f'Активная прогрессия {profile_label} меняет размер риска, но не повышает качество направления. '
                            f"Четыре последовательных убытка полного цикла дают −{sum(profile['steps'])} "
                            'виртуальных единиц до следующего цикла.')
    lines.extend(('', '## Ограничения интерпретации', '',
        '- Это DEMO с виртуальными средствами. OTC — отдельный брокерский поток; он не представляет обычный валютный рынок и не взаимозаменяем с ним.',
        '- Выборка короткая, соседние прогнозы и сделки зависимы; паузы, поздние пакеты и пропущенные котировки меняют наблюдаемую выборку. Длительность ночи не равна длительности пригодных наблюдений.',
        '- Положительная подтверждённая прибыль на этом отрезке не доказывает торговое преимущество (edge) или будущую прибыльность. Направление прошедшего движения не является прогнозом.',
        '- ' + progression_risk,
        '- Неизвестный исход требует отдельной серверной сверки; отчёт не создаёт, не повторяет, не закрывает и не переклассифицирует заявки.', ''))
    return '\n'.join(lines)


def build_report(db, now=None, status=None):
    """Build Russian Markdown without changing the already read-only database."""
    stats = build_stats(db, now=now, status=status)
    text = _render_report(stats)
    # The independent calendar worker writes a dated, source-bound snapshot.
    # Reporting never starts a downloader or opens another writable ledger.
    try:
        location = next(row[2] for row in db.execute('PRAGMA database_list') if row[1]=='main')
        if not location:
            return text
        source = Path(location).resolve()
        cached = source.parent/'news_analytics.json'
        if not cached.is_file() or cached.stat().st_size>8_000_000:
            return text
        report = json.loads(cached.read_text(encoding='utf-8'))
        stamp = _number(report.get('generated_ts'))
        if (report.get('schema_version')!=1 or stamp is None or stamp>stats['as_of']
                or Path(report.get('source_path','')).resolve()!=source):
            return text
        from .news_analytics import render_report
        note = ('Последний сохранённый новостной срез старше трёх минут; время указано ниже.\n\n'
                if stats['as_of']-stamp>180 else '')
        return text+'\n\n'+note+render_report(report)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, StopIteration):
        return text


def _atomic_write(path, content):
    path = Path(path)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', newline='\n',
                prefix='.' + path.name + '.', suffix='.tmp', dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass


def main(argv=None):
    parser = argparse.ArgumentParser(description='Сформировать offline-отчёт из существующей базы без её изменения.')
    parser.add_argument('--folder', type=Path, required=True)
    parser.add_argument('--stats-json', type=Path, nargs='?', const=Path('report_stats.json'),
                        help='Дополнительно сохранить статистику в отдельный .json в папке отчёта.')
    args = parser.parse_args(argv)
    folder = args.folder.resolve()
    if not folder.is_dir() or not (folder / 'analysis.sqlite3').is_file():
        print('Отчёт не создан: папка или analysis.sqlite3 отсутствует.', file=sys.stderr)
        return 2
    target = None
    if args.stats_json is not None:
        candidate = args.stats_json if args.stats_json.is_absolute() else folder / args.stats_json
        try:
            target = candidate.resolve()
            protected = tuple(folder / name for name in (
                'analysis.sqlite3', 'analysis.sqlite3-wal', 'analysis.sqlite3-shm',
                'analysis.sqlite3-journal', 'status.json', 'summary.json',
                'event_schema.json', 'night.lock', 'stop.request', 'report.md'))
            unsafe = target.parent != folder or target.suffix.lower() != '.json'
            for input_path in protected:
                if target == input_path.resolve() or (target.exists() and input_path.exists()
                                                       and target.samefile(input_path)):
                    unsafe = True
                    break
            if unsafe:
                print('Отчёт не создан: для статистики нужен отдельный .json в папке отчёта, '
                      'не совпадающий со служебными файлами.', file=sys.stderr)
                return 2
        except OSError:
            print('Отчёт не создан: недоступен путь дополнительной статистики.', file=sys.stderr)
            return 2
    status = None
    try:
        candidate = json.loads((folder / 'status.json').read_text(encoding='utf-8-sig'))
        if isinstance(candidate, dict):
            status = candidate
        else:
            print('status.json не содержит объект: статус будет н/д.', file=sys.stderr)
    except (OSError, ValueError):
        print('status.json отсутствует или не читается: статус будет н/д.', file=sys.stderr)
    try:
        with closing(open_readonly(folder / 'analysis.sqlite3')) as db:
            # One consistent read snapshot even if a separate collector is active.
            db.execute('BEGIN')
            stats = build_stats(db, status=status)
        _atomic_write(folder / 'report.md', _render_report(stats))
        if target is not None:
            _atomic_write(target, json.dumps(stats, ensure_ascii=False, indent=2, allow_nan=False) + '\n')
    except (sqlite3.Error, OSError, ValueError):
        print('Не удалось сформировать отчёт: проверьте доступность и схему базы и папки.', file=sys.stderr)
        return 1
    print('Offline-отчёт сохранён: report.md')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
