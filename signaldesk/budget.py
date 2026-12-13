"""Loss budget for the DEMO ledger: daily and weekly limits and a loss streak.

Read-only. The module reads closed rows of ``demo_orders`` and says whether the
budget is intact (OK), nearly used (WARN) or exhausted (STOP). It never places,
blocks or changes an order and it does not touch the staking engine: STOP is an
instruction to the person, not a switch. Limits are written in units of the
base stake, so the same rule fits a stake of 1 and a stake of 10.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import sqlite3
import sys
import time

DAY = 86400
WEEK = 7 * DAY
WARN_FRACTION = 0.8
DEFAULT_DAILY_UNITS = 20.0
DEFAULT_WEEKLY_UNITS = 50.0
DEFAULT_MAX_STREAK = 3
DEFAULT_UTC_OFFSET = 3.0
STATES = {'OK': 'в пределах бюджета', 'WARN': 'бюджет почти исчерпан',
          'STOP': 'проверка не пройдена: остановитесь', 'NO_DATA': 'нет закрытых сделок'}
NOTES = (
    'Лимит считается по чистому результату за период: прибыль уменьшает израсходованный '
    'лимит, но сверх лимита не увеличивает остаток.',
    'STOP — это сигнал человеку. Модуль ничего не блокирует и не меняет ставки.',
    'Прогрессия 1/3/9/27 при цепочке из четырёх проигрышей теряет 40 базовых ставок; '
    'дневной бюджет по умолчанию равен 20; этот отчёт сам исполнение не останавливает.',
    'Проверяется только выбранный локальный журнал. Положительный бюджет не заменяет '
    'проверку DEMO, баланса и запрет параллельных открытых сделок в исполнителе.',
)


def _number(value):
    try:
        return float(value) if type(value) in (int, float) and math.isfinite(value) else None
    except OverflowError:
        return None


def _positive(value, name):
    number = _number(value)
    if number is None or number <= 0:
        raise ValueError(name + ' must be a positive finite number')
    return number


def day_start(now, utc_offset):
    """UTC timestamp of the local midnight that precedes ``now``."""
    shift = utc_offset * 3600
    return math.floor((now + shift) / DAY) * DAY - shift


def _empty_risk():
    return dict(orders=0,status_counts={},known_stake_orders=0,known_stake_virtual=0.0,
                unknown_stake_orders=0,unknown_outcome_orders=0,reason_codes=[])


def _finite_sum(values):
    try:
        value=math.fsum(values)
    except (ValueError,OverflowError) as exc:
        raise ValueError('Ledger cash totals must remain finite') from exc
    if not math.isfinite(value):raise ValueError('Ledger cash totals must remain finite')
    return value


def _validate_risk(risk):
    names=('orders','known_stake_orders','unknown_stake_orders','unknown_outcome_orders')
    if (not isinstance(risk,dict) or any(type(risk.get(name)) is not int or risk[name]<0 for name in names)
            or risk['known_stake_orders']+risk['unknown_stake_orders']!=risk['orders']
            or risk['unknown_outcome_orders']>risk['orders']
            or not isinstance(risk.get('status_counts'),dict)
            or any(not isinstance(status,str) or not status or type(count) is not int or count<1
                   for status,count in risk['status_counts'].items())
            or sum(risk['status_counts'].values())!=risk['orders']
            or _number(risk.get('known_stake_virtual')) is None or risk['known_stake_virtual']<0
            or bool(risk['known_stake_orders'])!=(risk['known_stake_virtual']>0)
            or not isinstance(risk.get('reason_codes'),list)
            or any(not isinstance(code,str) for code in risk['reason_codes'])):
        raise ValueError('Valid unresolved-risk metadata required')
    if risk['unknown_stake_orders']:
        risk['reason_codes']=sorted(set(risk['reason_codes'])|{'UNKNOWN_STAKE_AMOUNT'})
    if risk['unknown_outcome_orders']:
        risk['reason_codes']=sorted(set(risk['reason_codes'])|{'UNRESOLVED_OUTCOME'})


def _reserve(risk,status,amount,*,unknown_outcome=False,codes=()):
    risk['orders']+=1
    label=status if isinstance(status,str) and status else 'UNRECORDED_STATUS'
    risk['status_counts'][label]=risk['status_counts'].get(label,0)+1
    if amount is None or amount<=0:
        risk['unknown_stake_orders']+=1
        codes=(*codes,'UNKNOWN_STAKE_AMOUNT')
    else:
        risk['known_stake_orders']+=1
        risk['known_stake_virtual']=_finite_sum((risk['known_stake_virtual'],amount))
    if unknown_outcome:
        risk['unknown_outcome_orders']+=1
        codes=(*codes,'UNRESOLVED_OUTCOME')
    risk['reason_codes']=sorted(set(risk['reason_codes']).union(codes))


def _conflicting_amount(encoded):
    if encoded is None:
        return False
    try:
        codes=json.loads(encoded) if isinstance(encoded,str) else encoded
    except (ValueError,TypeError):
        return True  # Unreadable conflict metadata cannot establish the stake.
    if not isinstance(codes,list) or any(not isinstance(code,str) for code in codes):
        return True
    return any('amount' in code.lower() and 'conflict' in code.lower() for code in codes)


def _snapshot(db,now):
    """Read an as-of ledger; future or unproved settlements never become cash."""
    columns = {row[1] for row in db.execute('PRAGMA table_info(demo_orders)')}
    required = {'status', 'amount', 'created', 'profit'}
    if not required.issubset(columns):
        raise ValueError('demo_orders has no required columns')
    closed_expr = 'closed' if 'closed' in columns else 'NULL'
    conflict_expr='conflict_reasons' if 'conflict_reasons' in columns else 'NULL'
    reason_expr='reason' if 'reason' in columns else 'NULL'
    settled, skipped, open_amount, open_count = [], 0, 0.0, 0
    open_unknown=False
    risk=_empty_risk()
    coverage=dict(source_rows=0,future_orders_excluded=0,confirmed_closed=0)
    for status, amount, created, profit, closed, conflict, reason in db.execute(
            'SELECT status,amount,created,profit,' + closed_expr + ',' + conflict_expr + ',' + reason_expr +
            ' FROM demo_orders ORDER BY created'):
        coverage['source_rows']+=1
        amount, created, profit = _number(amount), _number(created), _number(profit)
        if created is not None and created>now:
            coverage['future_orders_excluded']+=1
            continue
        if status=='REJECTED':
            continue
        codes=[]
        if (_conflicting_amount(conflict) or isinstance(reason,str) and
                'amount' in reason.lower() and 'conflict' in reason.lower()):
            amount=None;codes.append('AMOUNT_COPY_CONFLICT')
        if created is None or created<0:
            codes.append('ORDER_CREATED_TIME_UNVERIFIED')
        if status in ('OPEN','INTENT'):
            open_count+=1
            if amount is not None and amount>0:
                open_amount=_finite_sum((open_amount,amount))
            else:open_unknown=True
            _reserve(risk,status,amount,unknown_outcome=bool(codes),codes=codes)
            continue
        moment = _number(closed)
        if status!='CLOSED':
            codes.append('UNRESOLVED_STATUS' if status in ('UNKNOWN','CLOSED_CONFLICT') else 'UNKNOWN_ORDER_STATUS')
        else:
            if profit is None:codes.append('CLOSED_PROFIT_UNKNOWN')
            if amount is None or amount<=0:codes.append('CLOSED_STAKE_AMOUNT_INVALID')
            if moment is None or moment<0:codes.append('CLOSED_SETTLEMENT_TIME_UNVERIFIED')
            elif moment>now:codes.append('CLOSED_SETTLEMENT_AFTER_ASOF')
            elif created is not None and moment<created:codes.append('CLOSED_BEFORE_CREATED')
        if status!='CLOSED' or codes:
            if status=='CLOSED':skipped+=1
            _reserve(risk,status,amount,unknown_outcome=True,codes=codes)
            continue
        settled.append((moment, amount, profit))
        coverage['confirmed_closed']+=1
    settled.sort()
    return dict(settled=settled,skipped=skipped,open_amount=None if open_unknown else open_amount,open_count=open_count,
                unresolved=risk,coverage=coverage)


def load_orders(db,now=None):
    """Compatibility tuple: settled, skipped, known OPEN/INTENT amount, count.

    Use analyze() for complete unresolved-risk metadata and an as-of budget.
    """
    row=_snapshot(db,time.time() if now is None else _positive(now,'now'))
    return row['settled'],row['skipped'],row['open_amount'],row['open_count']


def _saved_base(db):
    columns={row[1] for row in db.execute('PRAGMA table_info(staking_state)')}
    if not {'id','base_stake'}<=columns:
        return None,'unavailable'
    rows=db.execute('SELECT id,base_stake FROM staking_state').fetchall()
    if not rows:return None,'unavailable'
    if (len(rows)==1 and type(rows[0][0]) is int and rows[0][0]==1 and
            type(rows[0][1]) is int and rows[0][1] in (1,10)):
        return float(rows[0][1]),'saved_staking_state'
    return None,'invalid_saved_staking_state'


def _period(settled, since, now, limit):
    rows = [profit for moment, _, profit in settled if since <= moment <= now]
    net = _finite_sum(rows)
    used = max(0.0, -net)
    return dict(since=since, closed=len(rows), net=net, limit=limit, loss_used=used,
                remaining=max(0.0, limit - used), used_fraction=used / limit)


def _streaks(profits):
    longest = run = 0
    for profit in profits:
        run = run + 1 if profit < 0 else 0
        longest = max(longest, run)
    return run, longest


def _drawdown(profits):
    peak = total = worst = 0.0
    for profit in profits:
        total += profit
        peak = max(peak, total)
        worst = max(worst, peak - total)
    return worst


def evaluate(settled, now, base_stake=None, daily_units=DEFAULT_DAILY_UNITS,
             weekly_units=DEFAULT_WEEKLY_UNITS, max_streak=DEFAULT_MAX_STREAK,
             utc_offset=DEFAULT_UTC_OFFSET, next_stake=None, open_amount=0.0, open_count=0,
             skipped=0,unresolved=None,coverage=None,base_stake_source=None):
    now = _positive(now, 'now')
    daily_units = _positive(daily_units, 'daily limit')
    weekly_units = _positive(weekly_units, 'weekly limit')
    if type(max_streak) is not int or max_streak < 1:
        raise ValueError('max loss streak must be a positive integer')
    offset = _number(utc_offset)
    if offset is None or not -12 <= offset <= 14:
        raise ValueError('UTC offset must be between -12 and 14 hours')
    if next_stake is not None:
        next_stake = _positive(next_stake, 'next stake')
    risk=json.loads(json.dumps(unresolved,allow_nan=False)) if unresolved is not None else _empty_risk()
    if unresolved is None:
        if type(open_count) is not int or open_count<0 or type(skipped) is not int or skipped<0:
            raise ValueError('Valid unresolved order counts required')
        known=_number(open_amount)
        if known is None or known<0:raise ValueError('Valid pending stake sum required')
        if open_count:
            risk.update(orders=open_count,status_counts={'OPEN_OR_INTENT':open_count},
                known_stake_orders=open_count if known>0 else 0,known_stake_virtual=known,
                unknown_stake_orders=0 if known>0 else open_count,
                reason_codes=[] if known>0 else ['UNKNOWN_STAKE_AMOUNT'])
        elif known:
            raise ValueError('Pending stake requires a pending order count')
        for _ in range(skipped):
            _reserve(risk,'INCOMPLETE_CLOSED',None,unknown_outcome=True,codes=('CLOSED_PROFIT_UNKNOWN',))
    _validate_risk(risk)
    valid=[]
    for moment,amount,profit in settled:
        if any(_number(value) is None for value in (moment,amount,profit)) or moment<0 or amount<=0:
            raise ValueError('Settled rows require finite time, positive stake and finite profit')
        if moment>now:
            _reserve(risk,'CLOSED_AFTER_ASOF',amount,unknown_outcome=True,codes=('CLOSED_SETTLEMENT_AFTER_ASOF',))
        else:valid.append((moment,amount,profit))
    settled=sorted(valid)
    stakes = [amount for _, amount, _ in settled]
    if base_stake is None:
        base_stake = min(stakes) if stakes else None
        base_stake_source=base_stake_source or ('descriptive_min_closed_stake' if stakes else 'unavailable')
    else:
        base_stake = _positive(base_stake, 'base stake')
        base_stake_source=base_stake_source or 'explicit_argument'
    authoritative_base=base_stake is not None and base_stake_source in ('explicit_argument','saved_staking_state')
    risk['total_reserved_virtual']=None if risk['unknown_stake_orders'] else risk['known_stake_virtual']
    risk['scope']='unresolved_orders_in_this_local_ledger_only'
    codes=list(risk['reason_codes'])
    if not settled:codes.append('NO_SETTLED_DATA')
    if not authoritative_base:
        codes.append('BASE_STAKE_DESCRIPTIVE_ONLY' if base_stake is not None else 'BASE_STAKE_UNAVAILABLE')
    if base_stake_source=='invalid_saved_staking_state':codes.append('SOURCE_BASE_STAKE_INVALID')
    result = dict(state='ready', executed_trade_profit=False, as_of=now, utc_offset=offset,
                  base_stake=base_stake, skipped_without_result=skipped,
                  base_stake_source=base_stake_source,base_stake_authoritative=authoritative_base,
                  base_stake_scope='current_budget_limits_not_historical_order_profiles',
                  unresolved=risk,coverage=coverage or {},risk_scope='current_local_ledger_only',
                  settled_orders=len(settled),
                  open_orders=open_count, open_amount=open_amount,
                  limits_units=dict(daily=daily_units, weekly=weekly_units, max_loss_streak=max_streak),
                  notes=list(NOTES))
    today=week=None
    if base_stake is not None:
        today = _period(settled, day_start(now, offset), now, _positive(daily_units*base_stake,'daily cash limit'))
        week = _period(settled, now - WEEK, now, _positive(weekly_units*base_stake,'weekly cash limit'))
    # The streak runs over every settled order up to now: a night break does not reset it.
    ordered = [profit for moment, _, profit in settled if moment <= now]
    current, longest = _streaks(ordered)
    recent = [profit for moment, _, profit in settled if now - WEEK <= moment <= now]
    reasons, warn = [], []
    for name, period, code in (('день', today,'DAILY_LOSS_LIMIT'), ('неделя', week,'WEEKLY_LOSS_LIMIT')):
        if period is None:continue
        period['reserved_known_stake']=risk['known_stake_virtual']
        period['remaining_after_known_reservations']=max(0.0,period['remaining']-risk['known_stake_virtual'])
        period['remaining_after_all_reservations']=(None if risk['unknown_stake_orders'] else
                                                   period['remaining_after_known_reservations'])
        if period['used_fraction'] >= 1:
            reasons.append('лимит потерь: ' + name)
            codes.append(code)
        elif period['used_fraction'] >= WARN_FRACTION:
            warn.append('использовано 80% лимита: ' + name)
        if risk['known_stake_virtual']>period['remaining']:
            reasons.append('неопределённые ставки превышают остаток: '+name)
            codes.append('UNRESOLVED_STAKE_EXCEEDS_BUDGET')
    if current >= max_streak:
        reasons.append('серия проигрышей: %d подряд' % current)
        codes.append('LOSS_STREAK_LIMIT')
    elif current == max_streak - 1 and max_streak > 1:
        warn.append('до лимита серии остался один проигрыш')
    if risk['unknown_outcome_orders']:reasons.append('исходы заявок требуют уточнения')
    if risk['unknown_stake_orders']:reasons.append('сумма неопределённых ставок неизвестна')
    status = 'STOP' if reasons else 'NO_DATA' if not settled else 'WARN' if warn else 'OK'
    result.update(status=status, status_text=STATES[status], reasons=reasons + warn,
                  today=today, week=week, loss_streak=current,
                  longest_loss_streak_week=_streaks(recent)[1],
                  max_drawdown_week=_drawdown(recent), max_stake_week=max(
                      [amount for moment, amount, _ in settled if now - WEEK <= moment <= now] or [0.0]))
    if next_stake is not None:
        room=(min(today['remaining_after_known_reservations'],week['remaining_after_known_reservations'])
              if today is not None and week is not None and not risk['unknown_stake_orders'] else None)
        blockers=list(codes)
        if room is not None and next_stake>room:blockers.append('NEXT_STAKE_EXCEEDS_REMAINING_BUDGET')
        allowed=(status in ('OK','WARN') and authoritative_base and bool(settled) and
                 not risk['unknown_outcome_orders'] and not risk['unknown_stake_orders'] and
                 room is not None and next_stake<=room)
        result['next_stake'] = dict(amount=next_stake, room=room,
                                    allowed=allowed,reason_codes=sorted(set(blockers)),
                                    scope='budget_only_not_order_authorization',
                                    execution_guards_still_required=True)
    result['reason_codes']=sorted(set(codes))
    return result


def analyze(db, now, **options):
    now=_positive(now,'now')
    row=_snapshot(db,now)
    if options.get('base_stake') is None:
        base,source=_saved_base(db)
        if base is not None:options['base_stake']=base
        if source!='unavailable':options['base_stake_source']=source
    return evaluate(row['settled'], now, open_amount=row['open_amount'], open_count=row['open_count'],
                    skipped=row['skipped'],unresolved=row['unresolved'],coverage=row['coverage'],**options)


def _money(value):
    return 'н/д' if value is None else '%.2f' % value


def render_table(result):
    lines = ['Бюджет потерь: %s' % result['status_text']]
    local = timezone(timedelta(hours=result['utc_offset']))
    stamp = datetime.fromtimestamp(result['as_of'], local).strftime('%Y-%m-%d %H:%M')
    lines.append('На момент %s (UTC%+g). Базовая ставка %s.' % (
        stamp, result['utc_offset'], _money(result['base_stake'])))
    lines.append('Источник базы: %s; это не ретроразметка исторических профилей.' % result['base_stake_source'])
    if not result['base_stake_authoritative']:
        lines.append('Минимум старых ставок — только описание; для проверки следующей ставки нужна явная база или сохранённый профиль.')
    if not result['settled_orders']:
        lines.append('Подтверждённых закрытых демосделок с результатом пока нет; это не разрешение на вход.')
    for title, key in (('День', 'today'), ('7 суток', 'week')):
        period = result[key]
        if period is None:continue
        lines.append('%-8s сделок %3d | итог %9s | потери %8s из %8s (%3.0f%%) | остаток %8s' % (
            title, period['closed'], _money(period['net']), _money(period['loss_used']),
            _money(period['limit']), period['used_fraction'] * 100, _money(period['remaining'])))
    lines.append('Проигрышей подряд сейчас: %d (лимит %d). Самая длинная серия за неделю: %d.' % (
        result['loss_streak'], result['limits_units']['max_loss_streak'],
        result['longest_loss_streak_week']))
    lines.append('Максимальная просадка за 7 суток: %s. Самая большая ставка: %s.' % (
        _money(result['max_drawdown_week']), _money(result['max_stake_week'])))
    risk=result['unresolved']
    if risk['orders']:
        lines.append('Неопределённых заявок: %d; известные ставки %s зарезервированы; неизвестных сумм: %d.' % (
            risk['orders'],_money(risk['known_stake_virtual']),risk['unknown_stake_orders']))
        lines.append('Статусы риска: %s.' % json.dumps(risk['status_counts'],ensure_ascii=False,sort_keys=True))
    if result['skipped_without_result']:
        lines.append('Неполных или неподтверждённых закрытий (не учтены в прибыли): %d.' % result['skipped_without_result'])
    nxt = result.get('next_stake')
    if nxt:
        lines.append('Следующая ставка %s: %s (свободно %s).' % (
            _money(nxt['amount']), 'вписывается только в бюджет' if nxt['allowed'] else 'НЕЛЬЗЯ', _money(nxt['room'])))
        lines.append('Это не разрешение заявки: DEMO, баланс и запрет параллельных сделок проверяет исполнитель.')
    for reason in result['reasons']:
        lines.append('! ' + reason)
    lines.append('Коды проверки: %s.' % ', '.join(result['reason_codes']))
    lines.extend(['', *result['notes']])
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description='Бюджет потерь по демосделкам (только чтение, ничего не блокирует).')
    parser.add_argument('--folder', required=True, help='папка сессии с analysis.sqlite3')
    parser.add_argument('--now', type=float, help='момент расчёта (UTC timestamp), по умолчанию сейчас')
    parser.add_argument('--base-stake', type=float, help='явная база лимитов; иначе сохранённый профиль или описательный минимум закрытых')
    parser.add_argument('--daily-limit', type=float, default=DEFAULT_DAILY_UNITS,
                        help='дневной лимит потерь в базовых ставках (по умолчанию %g)' % DEFAULT_DAILY_UNITS)
    parser.add_argument('--weekly-limit', type=float, default=DEFAULT_WEEKLY_UNITS,
                        help='недельный лимит потерь в базовых ставках (по умолчанию %g)' % DEFAULT_WEEKLY_UNITS)
    parser.add_argument('--max-loss-streak', type=int, default=DEFAULT_MAX_STREAK)
    parser.add_argument('--utc-offset', type=float, default=DEFAULT_UTC_OFFSET,
                        help='смещение местных суток от UTC в часах (по умолчанию %g)' % DEFAULT_UTC_OFFSET)
    parser.add_argument('--next-stake', type=float, help='проверить, укладывается ли следующая ставка в остаток')
    parser.add_argument('--table', action='store_true', help='текстовая таблица вместо JSON')
    args = parser.parse_args(argv)
    path = Path(args.folder) / 'analysis.sqlite3'
    if not path.is_file():
        print('analysis.sqlite3 not found', file=sys.stderr)
        return 2
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=10)) as db:
            db.execute('BEGIN')
            result = analyze(db, time.time() if args.now is None else args.now,
                             base_stake=args.base_stake, daily_units=args.daily_limit,
                             weekly_units=args.weekly_limit, max_streak=args.max_loss_streak,
                             utc_offset=args.utc_offset, next_stake=args.next_stake)
    except (sqlite3.Error, OSError, ValueError, OverflowError) as error:
        print(json.dumps(dict(state='unavailable', error_code='BUDGET_UNAVAILABLE', detail=str(error)),
                         ensure_ascii=False))
        return 2
    print(render_table(result) if args.table else json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    return 3 if result['status'] == 'STOP' else 0


if __name__ == '__main__':
    sys.exit(main())
