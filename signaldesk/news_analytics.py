"""Read-only calendar context and observed price reactions for research reports.

No network requests, strategy decisions, orders, or ledger migrations belong here.
An economic release's outcome is not inferred from its forecast or a price move.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone
import math
from pathlib import Path
import sqlite3
import time

from .signal_selection import is_currency_pair


MOSCOW = timezone(timedelta(hours=3))
HORIZONS = (1, 5, 15)
MAX_EVENTS = 200
MAX_ASSETS = 200
QUOTE_TOLERANCE = 10
WINDOW = 86400


def _number(value):
    return float(value) if type(value) in (int, float) and math.isfinite(value) else None


def _text(value, limit=240):
    """Keep external text a single plain table cell, never Markdown markup."""
    text = ' '.join(str(value or '').split())[:limit]
    for character in ('\\', '|', '`', '*', '_', '[', ']', '<', '>', '#'):
        text = text.replace(character, '\\'+character)
    return text


def _stamp(value):
    number = _number(value)
    if number is None:
        return 'н/д'
    try:
        return datetime.fromtimestamp(number, MOSCOW).strftime('%d.%m %H:%M') + ' МСК'
    except (OverflowError, ValueError, OSError):
        return 'н/д'


def _asset_label(asset):
    pair = asset[:6].upper()
    return pair[:3]+'/'+pair[3:]+(' OTC' if asset.lower().endswith('_otc') else '')


def _known_from(event):
    """The current version cannot be known before its first observation."""
    original = _number(event.get('first_seen_ts'))
    revised = _number(event.get('revision_first_seen_ts',event.get('first_seen_ts')))
    return max(original,revised) if original is not None and revised is not None else None


def _columns(db, table):
    return {row[1] for row in db.execute('PRAGMA table_info('+table+')')}


def _quote(db, asset, target, now):
    """First timely stream observation in [target,target+10], known by now."""
    if target > now:
        return None
    rows = db.execute('''SELECT ts,received,price FROM quotes
        WHERE asset=? AND kind='stream' AND ts>=? AND ts<=? AND ts<=?
            AND received<=? AND received>=ts AND received-ts<=?
        ORDER BY ts LIMIT 20''',
        (asset,target,target+QUOTE_TOLERANCE,now,now,QUOTE_TOLERANCE))
    for ts, received, price in rows:
        if all(_number(value) is not None for value in (ts,received,price)) and price > 0:
            return {'ts':ts,'received_ts':received,'price':price}
    return None


def _reaction(db, asset, event_ts, now):
    baseline = _quote(db,asset,event_ts,now)
    result = {'asset':asset,'label':_asset_label(asset),
              'market':'OTC' if asset.lower().endswith('_otc') else 'regular',
              'interpretation':'context_only' if asset.lower().endswith('_otc') else 'observed_association',
              'baseline':baseline,'horizons':{}}
    for minutes in HORIZONS:
        target = event_ts+minutes*60
        quote = _quote(db,asset,target,now)
        status = ('waiting' if target>now else 'no_baseline' if baseline is None
                  else 'observed' if quote else 'awaiting_quote' if now<target+QUOTE_TOLERANCE
                  else 'missing_quote')
        change = quote['price']-baseline['price'] if baseline and quote else None
        percent = (change/baseline['price']*100) if change is not None else None
        if percent is not None and not math.isfinite(percent):
            percent = None
        result['horizons'][str(minutes)] = dict(target_ts=target,status=status,quote=quote,
                                               change=change,change_percent=percent)
    return result


def _predictions(db, assets, event_ts, first_seen, now, columns):
    empty = {'observed':0,'known_event_at_prediction':0,'retrospective':0,
             'outcomes':{'WIN':0,'LOSS':0,'TIE':0,'VOID':0,'OTHER':0},
             'known_event_outcomes':{'WIN':0,'LOSS':0,'TIE':0,'VOID':0,'OTHER':0}}
    if not assets or not {'asset','created','due','status','outcome'} <= columns:
        return empty
    counts, known_counts = Counter(), Counter()
    observed = known = 0
    for asset in assets:
        rows = db.execute('''SELECT created,due,status,outcome FROM predictions
            WHERE asset=? AND created>=? AND created<=? AND created<=? AND due<=?
                AND status IN ('CLOSED','VOID')''',
            (asset,event_ts-300,event_ts+900,now,now))
        for created,due,status,outcome in rows:
            if (_number(created) is None or _number(due) is None or due<created):
                continue
            category = 'VOID' if status=='VOID' else outcome if outcome in ('WIN','LOSS','TIE') else 'OTHER'
            observed += 1
            counts[category] += 1
            if first_seen is not None and first_seen<=min(created,event_ts):
                known += 1
                known_counts[category] += 1
    empty.update(observed=observed,known_event_at_prediction=known,
                 retrospective=observed-known)
    for name in empty['outcomes']:
        empty['outcomes'][name] = counts[name]
        empty['known_event_outcomes'][name] = known_counts[name]
    return empty


def _source(db, now):
    quote_columns = _columns(db,'quotes')
    prediction_columns = _columns(db,'predictions')
    result = {'status':'missing_quotes_schema','assets':[], 'asset_count':0,
              'first_stream_ts':None,'last_stream_ts':None,'assets_truncated':False}
    if not {'asset','ts','price','kind','received'} <= quote_columns:
        return result,prediction_columns
    # Walk distinct asset keys with index seeks. DISTINCT+time filters and
    # per-asset MIN/MAX would scan millions of ticks every reporting cycle.
    candidate = db.execute('SELECT asset FROM quotes WHERE asset IS NOT NULL ORDER BY asset LIMIT 1').fetchone()
    assets, bounds = [], []
    inspected = 0
    while candidate and inspected<1000:
        asset = candidate[0]
        inspected += 1
        if is_currency_pair(asset):
            parameters = (asset,now-WINDOW,now,now,QUOTE_TOLERANCE)
            query = '''SELECT ts FROM quotes WHERE asset=? AND kind='stream'
                AND ts BETWEEN ? AND ? AND received<=? AND received>=ts AND received-ts<=?
                AND price>0 ORDER BY ts '''
            first = db.execute(query+'ASC LIMIT 1',parameters).fetchone()
            if first:
                if len(assets)==MAX_ASSETS:
                    result['assets_truncated'] = True
                    break
                last = db.execute(query+'DESC LIMIT 1',parameters).fetchone()
                assets.append(asset)
                bounds.append((first[0],last[0]))
        candidate = db.execute('SELECT asset FROM quotes WHERE asset>? ORDER BY asset LIMIT 1',(asset,)).fetchone()
    if candidate and inspected>=1000:
        result['assets_truncated'] = True
    result.update(status='ready' if assets else 'no_stream_data',assets=assets,asset_count=len(assets),
                  first_stream_ts=min((r[0] for r in bounds),default=None),
                  last_stream_ts=max((r[1] for r in bounds),default=None))
    return result,prediction_columns


def build_report(source_path, calendar_store, now=None):
    """Build a bounded JSON-serializable report without modifying either ledger.

    CalendarStore supplies observations known at ``now``; actual release numbers
    remain unavailable when the schedule export does not supply them. Price
    changes and prediction results are per event and must not be summed across
    overlapping event windows.
    """
    now = time.time() if now is None else _number(now)
    if now is None or now<0:
        raise ValueError('A finite nonnegative report timestamp is required')
    source_path = Path(source_path)
    if source_path.is_dir():
        source_path /= 'analysis.sqlite3'
    events = calendar_store.events(as_of=now,start=now-WINDOW,end=now+WINDOW)
    valid = [dict(event) for event in events
             if _number(event.get('scheduled_ts')) is not None
             and now-WINDOW<=event['scheduled_ts']<=now+WINDOW
             and _number(event.get('first_seen_ts')) is not None
             and event['first_seen_ts']<=now
             and _known_from(event) is not None and _known_from(event)<=now]
    # Keep upcoming events visible when an unusually busy past day reaches cap.
    ordered = sorted(valid,key=lambda e:(e['scheduled_ts']<now,abs(e['scheduled_ts']-now),str(e.get('event_key',''))))
    selected = sorted(ordered[:MAX_EVENTS],key=lambda e:(e['scheduled_ts'],str(e.get('event_key',''))))
    report = {'schema_version':1,'generated_ts':now,
              'calendar_health':calendar_store.health(as_of=now),
              'window':{'start':now-WINDOW,'end':now+WINDOW},
              'source_coverage':{'status':'unavailable','assets':[],'asset_count':0},
              'events':[], 'events_truncated':len(valid)>MAX_EVENTS,
              'limitations':[
                  'Календарь содержит расписание, прогноз и предыдущее значение; фактические результаты экспортом не передаются.',
                  'Время событий приблизительное и может меняться; отсутствие события не означает отсутствие новостного риска.',
                  'События, впервые полученные после публикации, анализируются только ретроспективно.',
                  'Реакция — наблюдаемое изменение цены, причинное влияние новости не установлено.',
                  'Для OTC это только новостной контекст: связь с котировками реального валютного рынка не подтверждена.',
                  'Окна событий могут перекрываться; результаты прогнозов по разным событиям не суммируются.',
                  'Отчёт не меняет торговые правила и не отправляет заявки.',
              ]}
    db = None
    prediction_columns = set()
    try:
        db = sqlite3.connect(source_path.resolve().as_uri()+'?mode=ro',uri=True,timeout=2)
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        report['source_coverage'],prediction_columns = _source(db,now)
        assets = report['source_coverage']['assets']
        for event in selected:
            currency = str(event.get('currency','')).upper()
            relevant = [asset for asset in assets if currency=='ALL' or currency in (asset[:3].upper(),asset[3:6].upper())]
            timestamp = event['scheduled_ts']
            known_from = _known_from(event)
            event.update(timing='upcoming' if timestamp>now else 'recent',
                         known_from_ts=known_from,
                         seen_before_event=known_from<=timestamp,
                         retrospective_only=known_from>timestamp,
                         actual=None,actual_available=False,matched_assets=relevant)
            event['reactions'] = [_reaction(db,asset,timestamp,now) for asset in relevant] if timestamp<=now and report['source_coverage']['status']=='ready' else []
            event['predictions'] = _predictions(db,relevant,timestamp,known_from,now,prediction_columns)
            report['events'].append(event)
    except (OSError,sqlite3.Error):
        # A missing or partial source never creates a file or erases the agenda.
        report['source_coverage'] = {'status':'unavailable','assets':[],'asset_count':0}
        report['events'] = []
        for event in selected:
            known_from = _known_from(event)
            event.update(timing='upcoming' if event['scheduled_ts']>now else 'recent',
                         known_from_ts=known_from,
                         seen_before_event=known_from<=event['scheduled_ts'],
                         retrospective_only=known_from>event['scheduled_ts'],
                         actual=None,actual_available=False,matched_assets=[],reactions=[],
                         predictions=_predictions(None,[],0,None,now,set()))
            report['events'].append(event)
    finally:
        if db is not None:
            db.rollback()
            db.close()
    return report


def render_report(report):
    """Render the reusable Russian analysis without inventing probabilities."""
    health = report.get('calendar_health',{})
    coverage = report.get('source_coverage',{})
    calendar_status = {'ok':'актуален','stale':'устарел','unavailable':'недоступен'}
    source_status = {'ready':'есть данные','unavailable':'недоступен','no_stream_data':'пока нет данных',
                     'missing_quotes_schema':'нет таблицы потоковых котировок'}
    lines = ['# Новостная аналитика SignalDesk','',
             'Срез: '+_stamp(report.get('generated_ts'))+'.',
             'Источник: Forex Factory, недельный экспорт расписания.',
             'Календарь: '+_text(calendar_status.get(health.get('status'),'статус неизвестен'))+
             '; последнее успешное обновление: '+_stamp(health.get('last_success'))+'.',
             'Поток котировок: '+_text(source_status.get(coverage.get('status'),'статус неизвестен'))+
             '; валютных пар: '+str(coverage.get('asset_count',0))+'.',
             'Покрытие: '+_stamp(coverage.get('first_stream_ts'))+' — '+_stamp(coverage.get('last_stream_ts'))+'.',
             '', 'Факт / отклонение от прогноза: недоступно в выбранном экспорте.','']
    for timing,title in (('upcoming','Ближайшие события'),('recent','Недавние события')):
        rows = [event for event in report.get('events',[]) if event.get('timing')==timing]
        lines += ['## '+title,'']
        if not rows:
            lines += ['Нет событий в полученном расписании за выбранное окно.','']
            continue
        lines += ['| Время | Валюта | Важность | Событие | Прогноз | Предыдущее |',
                  '| --- | --- | --- | --- | --- | --- |']
        for event in rows:
            cells = (_stamp(event['scheduled_ts']),event.get('currency'),event.get('impact'),
                     event.get('title'),event.get('forecast') or '—',event.get('previous') or '—')
            lines.append('| '+' | '.join(_text(v) for v in cells)+' |')
        lines.append('')
    lines += ['## Реакция котировок и результаты прогнозов','']
    rows = [event for event in report.get('events',[]) if event.get('timing')=='recent']
    if not rows:
        lines += ['Наблюдений за событиями пока нет.','']
    for event in rows:
        lines += ['### '+_stamp(event['scheduled_ts'])+' · '+_text(event.get('currency'))+' · '+_text(event.get('title')),'']
        if event.get('known_from_ts')!=event.get('first_seen_ts'):
            lines += ['Текущая версия времени/прогноза/предыдущего значения получена '+_stamp(event.get('known_from_ts'))+
                      '; более ранним прогнозам эта версия не приписывается.','']
        if event.get('retrospective_only'):
            lines += ['Получено после события: только ретроспективный анализ, без заявления о заранее известной новости.','']
        reactions = event.get('reactions',[])
        if not reactions:
            lines += ['Нет покрытия подходящих валютных пар потоковыми котировками.','']
        else:
            lines += ['| Пара | Через 1 мин | Через 5 мин | Через 15 мин |',
                      '| --- | --- | --- | --- |']
            statuses = {'waiting':'ожидание','awaiting_quote':'ждём котировку',
                        'no_baseline':'нет исходной цены','missing_quote':'нет котировки'}
            for reaction in reactions:
                values = [_text(reaction['label'])+(' · контекст' if reaction['market']=='OTC' else '')]
                for minute in HORIZONS:
                    horizon = reaction['horizons'][str(minute)]
                    if horizon['status']=='observed':
                        percent = horizon['change_percent']
                        values.append(f"{horizon['change']:+.6g} ({percent:+.4f}%)" if percent is not None else 'н/д')
                    else:
                        values.append(statuses.get(horizon['status'],'н/д'))
                lines.append('| '+' | '.join(values)+' |')
            lines.append('')
        predictions = event.get('predictions',{})
        counts = predictions.get('outcomes',{})
        lines += [f"Закрытые/VOID прогнозы в окне −5…+15 мин: {predictions.get('observed',0)}; "
                  f"WIN {counts.get('WIN',0)}, LOSS {counts.get('LOSS',0)}, TIE {counts.get('TIE',0)}, VOID {counts.get('VOID',0)}.",
                  f"Событие было известно при формировании: {predictions.get('known_event_at_prediction',0)}; "
                  f"только ретроспективно: {predictions.get('retrospective',0)}.",'']
    lines += ['## Ограничения','']
    lines += ['- '+_text(value,600) for value in report.get('limitations',[])]
    if report.get('events_truncated') or coverage.get('assets_truncated'):
        lines += ['','Выборка ограничена по числу событий/валютных пар.']
    return '\n'.join(lines)+'\n'
