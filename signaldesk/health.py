"""Small, allowlisted observability snapshot. Never a source of permissions."""
from __future__ import annotations

from datetime import datetime, timezone
import math
import re

from . import __version__

TRACKS = {'constant': 'Частота на обучении', 'logistic': 'Логистическая модель',
          'regime': 'Рынок и режим', 'pair': 'Пара и режим'}
FORWARD = {**TRACKS,'market_fit':'Своя модель рынка','asset_fit':'Своя модель пары'}
STRATEGIES = ('sma3_10', 'ema5_20', 'donchian20', 'rsi14', 'momentum5')


def obj(x):
    return x if isinstance(x, dict) else {}


def count(x):
    return x if type(x) is int and 0 <= x < 2**63 else None


def number(x):
    return x if type(x) in (float, int) and -1e15 < x < 1e15 and math.isfinite(x) else None


def fresh(stamp, now, limit=90):
    return number(stamp) is not None and 0 <= now-stamp <= limit


def moment(s):
    try:
        dt = datetime.fromisoformat(s.replace('Z', '+00:00'))
        return dt.timestamp() if dt.tzinfo else None
    except (ValueError, AttributeError, OSError, OverflowError):
        return None


def _comparison(doc, candidate=None):
    if (not doc or doc.get('eligible_for_live') is not False or doc.get('trading_enabled') is not False
            or (candidate is not None and candidate != doc.get('candidate_id'))):
        return None
    n = count(doc.get('n'))
    if n is None:
        return None
    rows = {}
    for key in TRACKS:
        item = obj(obj(doc.get('models')).get(key))
        rows[key] = dict(brier=number(item.get('brier')) if n else None,
                         log_loss=number(item.get('log_loss')) if n else None,
                         selected_n=count(item.get('selected_n')))
    return dict(n=n, minutes=count(doc.get('minutes')), models=rows)


def _windows(metrics):
    windows = {}
    for k in ('20', '100', '24h', '7d'):
        row = obj(obj(metrics.get('windows')).get(k))
        sample = {name: count(row.get(name)) for name in ('total','n','wins','losses','ties','rejected','pending')}
        if None in sample.values():
            continue
        if (sample['wins']+sample['losses']+sample['ties'] != sample['n']
                or sample['n']+sample['rejected']+sample['pending'] != sample['total']):
            continue
        for field in ('unit_ev','profit_factor','max_drawdown'):
            sample[field] = number(row.get(field)) if sample['n'] else None
        windows[k] = sample
    return windows


def message_inventory(metrics):
    row=obj(metrics.get('message_categories_24h'))
    values={name:count(row.get(name)) for name in ('forecast','emergency_observation','unknown','acknowledged')}
    if (None in values.values() or row.get('scope')!='this_source_acknowledged_messages'
            or row.get('counts_are_messages_not_forecasts') is not True
            or sum(values[k] for k in ('forecast','emergency_observation','unknown'))!=values['acknowledged']):
        return None
    return values


def message_lines(inventory,service=None):
    if inventory is None:
        return ['Разбивка сообщений по назначению пока недоступна; сообщения не считаются сделками.']
    lines=[f"Сообщения за 24 ч: с ID прогноза {inventory['forecast']}; "
           f"наблюдения о скачке {inventory['emergency_observation']}; неустановленный тип {inventory['unknown']}.",
           'Сообщение с ID прогноза не равнозначно проверенному исходу или исполненной сделке.']
    if service is not None:
        lines.append(f'Служебных объявлений бота по всем источникам отдельно — {service}.')
    return lines


def _preoutcome(data, key, now):
    if (data.get('state')!='ready' or data.get('comparison_source')!=key
            or not fresh(data.get('evaluated_at'),now) or data.get('trading_enabled') is not False):
        return None
    result={}
    for section,version in [('forward','shadow_forward_six_v1'),('candles','shadow_sma_closed_frames_v1')]:
        block=obj(data.get(section))
        if (block.get('version')!=version or block.get('as_of')!=data['evaluated_at']
                or block.get('seconds')!=86400 or block.get('trading_enabled') is not False
                or block.get('eligible_for_live') is not False):
            return None
        if section=='candles':
            for k in ('120_60','120_120','300_60','300_300'):
                row=obj(obj(block.get('windows')).get(k))
                r={s:count(row.get(s)) for s in ('n','wins','losses','ties','baseline_wins','total','minutes',
                                                  'abstain','rejected','unavailable','pending')}
                if (None in r.values() or r['n']!=r['wins']+r['losses'] or r['baseline_wins']>r['n']
                        or r['total']!=sum(r[x] for x in ('n','ties','abstain','rejected','unavailable','pending'))):
                    return None
                result.setdefault('candles',{})[k]=r
        else:
            result.update({k:count(block.get(k)) for k in ('n','wins','losses','ties','total','minutes')})
            if (None in result.values() or result['wins']+result['losses']!=result['n']
                    or result['n']+result['ties']!=result['total']):
                return None
            models=result['models']={}
            for name in FORWARD:
                row=obj(obj(block.get('models')).get(name))
                n,above=count(row.get('n')),count(row.get('at65'))
                brier,paired=number(row.get('brier')),number(row.get('paired_logistic_brier'))
                if (n is None or above is None or above>n or n>result['n'] or (name in TRACKS and n!=result['n'])
                        or (n and (None in (brier,paired) or not 0<=brier<=1 or not 0<=paired<=1))):
                    return None
                models[name]=dict(n=n,at65=above,brier=brier if n else None,paired=paired if n else None)
    return result


def frame_lines(learning):
    result=[]
    c=learning.get('capture')
    if c:
        result.append(f"Последняя группа SHADOW · вовремя сохранено {c['captured']} из {c['requested']}. "
                      f"Лимит времени помешал сохранить {c['budget_skips']}.")
    f=learning.get('forward')
    if f:
        result.extend(['','СВЕЧИ 2 И 5 МИНУТ · ПРОВЕРКА ЗА 24 ЧАСА'])
        for key,row in f['candles'].items():
            bar,horizon=(int(x)//60 for x in key.split('_'))
            n=row['n']
            label=f"Свеча {bar} мин, прогноз {horizon} мин"
            stats=(f"верно {row['wins']} из {n}, на минутных свечах {row['baseline_wins']} из {n}"
                   if n else 'проверенных направлений пока нет')
            result.append(f"{label} · {stats}. Ожидают {row['pending']}.")
        result.append('Один и тот же вход, одинаковый срок прогноза. Ничьи исключены из числа направлений.')
        result.append(f"Модели на минутных свечах · {f['n']} исходов без ничьих, {f['minutes']} минут с наблюдениями.")
        for name,label in FORWARD.items():
            r=f['models'][name]
            if r['n']:
                result.append(f"{label} · {r['n']} исходов · Brier {r['brier']:.6f}, основная модель {r['paired']:.6f}.")
    return result


def build(snapshot, selection, key, now):
    """Distinguish unavailable data, a valid zero and an independent pause."""
    services = obj(snapshot.get('services'))
    def info(name):
        item = obj(services.get(name))
        return obj(item.get('details')) if item.get('stale') is False else {}
    quotes = info('quotes')
    conn = obj(quotes.get('collector_connection'))
    prices = count(quotes.get('fresh_assets'))
    available = count(quotes.get('available'))
    flow = dict(connected=quotes.get('state') == 'collecting' if quotes else None,
                fresh_assets=prices, available=available, connected_seconds=number(conn.get('connected_seconds')),
                connections=count(conn.get('connections')))
    findings = []
    if not quotes:
        findings.append('Нет свежего статуса источника котировок.')
    elif quotes.get('state') == 'auth_required':
        findings.append('Демосессия отклонена. Проверьте локальный HAR.')
    elif not flow['connected'] or not prices:
        findings.append('Поток или свежие цены пока не подтверждены.')
    elif available and available > prices:
        findings.append(f'Без свежей цены {available-prices} из {available} доступных инструментов.')
    if info('telegram').get('error_code') == 'SOURCE_POLL_BUDGET_EXCEEDED':
        findings.append('Отправитель превысил время чтения прогнозов.')
    control = info('control')
    manual = control.get('manual_pause')
    manual = manual if type(manual) is bool else None
    if manual:
        findings.append('Включена ручная пауза сигналов.')
    if control.get('error_code') == 'TELEGRAM_TRANSPORT_ERROR':
        findings.append('Ошибка связи при обработке команд Telegram.')
    elif not control:
        findings.append('Нет актуального статуса команд Telegram.')
    if info('evaluation').get('reason') == 'SHADOW_EVALUATION_BUDGET_EXCEEDED':
        findings.append('Проверка SHADOW превысила лимит времени. Последний отчёт может устареть.')
    admission = None
    if selection.get('source_key') == key and fresh(moment(selection.get('at_utc')), now):
        data = obj(selection.get('candidate_admission'))
        tested, passed, rejected = (count(data.get(k)) for k in ('candidates_tested','admitted','rejected'))
        if (fresh(data.get('as_of'),now) and None not in (tested, passed, rejected)
                and passed+rejected == tested and not data.get('reason_codes')):
            failures = count(obj(data.get('reason_counts')).get('ADMISSION_NON_POSITIVE_ADJUSTED_EV', 0))
            slots, ending = selection.get('slots'), selection.get('finishing')
            admission = dict(tested=tested, admitted=passed, rejected=rejected, as_of=data['as_of'],
                             non_positive_ev=failures, slots=len(slots) if isinstance(slots,dict) else None,
                             finishing=len(ending) if isinstance(ending,dict) else None)
            if tested == 0:
                findings.append('Для проверки новых серий пока нет кандидатов.')
            elif not passed and failures == tested:
                findings.append(f'У всех {tested} кандидатов на новые серии нижняя оценка EV после поправки не выше нуля.')
            elif not passed:
                findings.append('На этапе отбора новых серий ни один кандидат не прошёл проверку.')
    if admission is None:
        findings.append('Нет свежего результата отбора новых серий.')
    metrics = obj(snapshot.get('telegram_evaluation'))
    status = info('telegram_analytics')
    valid = (metrics.get('source_key') == status.get('source_key') == key
             and fresh(metrics.get('as_of'),now,120) and status.get('evaluated_at') == metrics.get('as_of')
             and status.get('state') in ('ready','empty') and status.get('version') == metrics.get('version'))
    windows = _windows(metrics) if valid else {}
    notices = count(metrics.get('sent_without_prediction_24h')) if valid else None
    inventory=message_inventory(metrics) if valid else None
    service=obj(metrics.get('service_dispatch_24h'))
    service=(count(service.get('acknowledged')) if valid and
             service.get('scope')=='notice_dispatch_all_sources_not_attributed_to_this_analysis' else None)
    paused = count(status.get('paused_scopes')) if valid else None
    if paused:
        findings.append(f'Автопауза затрагивает отдельные пары и версии модели. Число блокировок — {paused}.')
    if '24h' not in windows:
        findings.append('Сводка Telegram неполна или устарела. Число сигналов неизвестно.')
    learner = info('learning')
    cid = learner.get('candidate_id')
    if not isinstance(cid,str) or not re.fullmatch(r'shadow_sma_meta_logistic_v1_[a-f0-9]{20}',cid):
        cid = None
    quality = {}
    if cid:
        for field in ('comparison_holdout','comparison_later','previous_comparison'):
            sample = _comparison(obj(learner.get(field)), None if field == 'previous_comparison' else cid)
            if sample:
                quality[field] = sample
    holdout = obj(learner.get('holdout'))
    learning = dict(model_version=cid, last_train=number(learner.get('last_fit_at')),
                    successful_fits=count(learner.get('successful_fits')),
                    mode='SHADOW_ONLY', promotion_allowed=False, quality=quality,
                    holdout_n=count(holdout.get('n')), brier=number(holdout.get('brier')),
                    baseline_brier=number(holdout.get('baseline_brier')))
    exposure=obj(holdout.get('temporal_exposure'))
    exposure={name:count(exposure.get(name)) for name in
              ('rows','joint_minutes','joint_utc_hours','joint_utc_days','max_rows_per_minute')}
    learning['holdout_exposure']=(exposure if cid and None not in exposure.values()
        and exposure['rows']==learning['holdout_n']
        and exposure['joint_utc_days']<=exposure['joint_utc_hours']<=exposure['joint_minutes']<=exposure['rows']
        and exposure['max_rows_per_minute']<=exposure['rows'] else None)
    learning['forward']=_preoutcome(info('evaluation'),key,now)
    c=info('capture')
    captured,requested,skips=(count(c.get('captured')),count(c.get('requested')),
                              count(obj(c.get('skipped')).get('CAPTURE_BUDGET_EXCEEDED',0)))
    if None not in (captured,requested,skips) and captured+skips<=requested:
        learning['capture']=dict(captured=captured,requested=requested,budget_skips=skips)
    return dict(schema_version=1, version=__version__, updated_at=datetime.fromtimestamp(now,timezone.utc).isoformat(),
                quotes=flow, selection=admission, telegram=dict(manual_pause=manual,
                auto_pause_scopes=paused, sent_without_prediction_24h=notices,
                message_categories_24h=inventory,service_dispatch_24h=service),
                signals=windows, learning=learning, findings=findings, diagnostic_only=True,
                trading_enabled=False, eligible_for_live=False)


def fmt(value):
    if value is None:
        return 'нет данных'
    if type(value) is bool:
        return 'да' if value else 'нет'
    return str(value)


def describe(doc):
    if not doc:
        return ['Сводка ещё не готова.']
    quotes, tg = doc['quotes'], doc['telegram']
    day = doc['signals'].get('24h',{})
    selection = doc['selection'] or {}
    return [
        f"Свежие цены — {fmt(quotes['fresh_assets'])} из {fmt(quotes['available'])}.",
        f"Новые серии. Рассмотрено {fmt(selection.get('tested'))}, допущено на этом этапе {fmt(selection.get('admitted'))}.",
        f"Основных слотов занято {fmt(selection.get('slots'))}, завершающихся серий {fmt(selection.get('finishing'))}.",
        f"За 24 ч подтверждено прогнозов {fmt(day.get('total'))}, из них с исходом {fmt(day.get('n'))}.",
        f"Сообщений без ID прогноза за 24 ч — {fmt(tg.get('sent_without_prediction_24h'))}.",
        f"Ручная пауза — {fmt(tg.get('manual_pause'))}. Автопауз — {fmt(tg.get('auto_pause_scopes'))}.",
        '', *message_lines(tg.get('message_categories_24h'),tg.get('service_dispatch_24h')),
        '', *doc['findings'], '',
        'Отбор новых серий, допуск конкретного сигнала и подтверждение отправки — разные этапы.',
        'SHADOW проверяет гипотезы и не управляет отправкой.'
    ]


def model_lines(learning):
    result = ['', 'ОЦЕНКА ВЕРОЯТНОСТЕЙ · ТОЛЬКО SHADOW',
              'Версия модели — '+fmt(learning.get('model_version'))]
    stamp = learning.get('last_train')
    if stamp and 0 < stamp <= 253402300799:
        result.append('Последнее обучение — '+datetime.fromtimestamp(stamp,timezone.utc).strftime('%d.%m.%Y %H:%M UTC'))
    exposure=learning.get('holdout_exposure')
    if exposure:
        result.extend([f"Проверка истории: {exposure['rows']} строк, {exposure['joint_minutes']} разных минут, "
                       f"{exposure['joint_utc_hours']} UTC-часов, {exposure['joint_utc_days']} UTC-дней.",
                       'Число временных групп не равно числу независимых исходов; эффективный размер выборки не оценён.'])
    result.extend(frame_lines(learning))
    for field, title in [('comparison_holdout','Контрольная выборка'),
                         ('comparison_later','После регистрации, пересчёт'),
                         ('previous_comparison','Предыдущая версия перед сменой')]:
        row = learning['quality'].get(field)
        if not row:
            continue
        result += ['',title+f" · {row['n']} исходов · {fmt(row['minutes'])} мин"]
        if not row['n']:
            result.append('Ожидаем проверенные результаты.')
            continue
        for key,label in TRACKS.items():
            track = row['models'][key]
            if track['brier'] is not None:
                result.append(f"{label}   Brier {track['brier']:.6f}    Отобрано {fmt(track['selected_n'])}")
    return result+['Меньшая ошибка Brier означает более точную оценку вероятности.']
