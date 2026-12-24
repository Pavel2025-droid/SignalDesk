"""Local, self-contained result charts. No network, order or credential API."""
from __future__ import annotations

from datetime import datetime, timezone
from html import escape
import math
import json
from pathlib import Path

from . import health
from .atomic_files import atomic_write_text as _atomic_write

COLORS = ('#2563eb', '#059669', '#9333ea', '#d97706', '#db2777', '#0891b2', '#64748b')


def _number(value):
    return type(value) in (int, float) and math.isfinite(value)


def _fmt(value):
    return f'{value:.5f}' if _number(value) else 'н/д'


def _curve(value):
    if not isinstance(value, list) or not value:
        return []
    # Refuse malformed data rather than drawing a misleading partial profit path.
    points = []
    previous = float('-inf')
    for row in value[:2000]:
        if (not isinstance(row, dict) or
                not all(_number(row.get(k)) for k in ('due', 'cumulative_units', 'drawdown_units')) or
                row['due'] < previous or row['drawdown_units'] < 0):
            return []
        previous = row['due']
        points.append(row)
    if len(value) > 2000:
        return []
    if len(points) > 300:
        indices = sorted({round(i*(len(points)-1)/299) for i in range(300)})
        points = [points[i] for i in indices]
    return points


def chart(series, field):
    values = [(str(name), _curve(curve)) for name, curve in series[:7]]
    values = [(name, points) for name, points in values if points]
    if not values:
        return '<p class="empty">Пока нет подтверждённых исходов для графика.</p>'
    xs = [p['due'] for _, points in values for p in points]
    ys = [p[field] for _, points in values for p in points] + [0.0]
    left, right, low, high = min(xs), max(xs), min(ys), max(ys)
    dx, dy = max(1.0, right-left), max(.0001, high-low)
    def x(v): return 60+850*(v-left)/dx
    def y(v): return 300-250*(v-low)/dy
    parts = ['<svg role="img" aria-label="Результат в единицах ставки" viewBox="0 0 960 350">',
             '<rect width="960" height="350" fill="white"/>',
             f'<path d="M60 {y(0):.2f}H910" stroke="#94a3b8" stroke-dasharray="5 5"/>',
             '<path d="M60 40V300H910" stroke="#cbd5e1" fill="none"/>']
    for index, (name, points) in enumerate(values):
        color = COLORS[index]
        poly = ' '.join(f'{x(p["due"]):.2f},{y(p[field]):.2f}' for p in points)
        parts.append(f'<polyline points="{poly}" fill="none" stroke="{color}" stroke-width="2"><title>{escape(name)}</title></polyline>')
        parts.append(f'<text x="{65+index%4*220}" y="{18+index//4*17}" fill="{color}" font-size="12">{escape(name[:28])}</text>')
        if len(points) == 1:
            p = points[0]
            parts.append(f'<circle cx="{x(p["due"]):.2f}" cy="{y(p[field]):.2f}" r="3" fill="{color}"/>')
    for value, pos in ((low, 300), (high, 50)):
        parts.append(f'<text x="3" y="{pos}" font-size="11">{value:.3f}</text>')
    for value, pos, anchor in ((left,60,'start'),(right,910,'end')):
        try: stamp = datetime.fromtimestamp(value,timezone.utc).strftime('%d.%m %H:%M UTC')
        except (ValueError, OverflowError, OSError): stamp = 'н/д'
        parts.append(f'<text x="{pos}" y="326" text-anchor="{anchor}" font-size="11">{stamp}</text>')
    parts.append('</svg>')
    return ''.join(parts)


def _table(rows):
    lines = ['<table><thead><tr><th>Набор</th><th>Возможности</th><th>Прогнозы</th><th>EV на прогноз</th><th>EV на возможность</th><th>Макс. просадка</th></tr></thead><tbody>']
    for label, item in rows:
        if not isinstance(item, dict):continue
        n = item.get('n',item.get('n_trades'))
        opportunities = item.get('n_opportunities',n)
        ev = item.get('unit_ev',item.get('trade_ev',item.get('trade_unit_ev')))
        opportunity_ev = item.get('opportunity_ev',item.get('opportunity_unit_ev',ev))
        dd = item.get('max_drawdown_units',item.get('max_drawdown_units_by_due',item.get('max_drawdown')))
        count = lambda value: str(value) if type(value) is int else 'н/д'
        lines.append('<tr>'+''.join('<td>'+escape(str(v))+'</td>' for v in
            (label,count(opportunities),count(n),_fmt(ev),_fmt(opportunity_ev),_fmt(dd)))+'</tr>')
    return ''.join(lines)+'</tbody></table>'


def recent_table(value):
    rows = value if isinstance(value,list) else []
    if not rows:return '<p class="empty">Подтверждённых отправленных сигналов пока нет.</p>'
    parts=['<h3>Последние сигналы и индивидуальная задержка</h3><table><thead><tr>'
           '<th>Пара</th><th>Направление</th><th>Формирование, UTC</th><th>Формирование → ACK, с</th>'
           '<th>Статус</th><th>Исход</th><th>Причина</th></tr></thead><tbody>']
    for row in rows[:20]:
        if not isinstance(row,dict):continue
        try: stamp=datetime.fromtimestamp(row['created'],timezone.utc).strftime('%d.%m %H:%M:%S')
        except (KeyError,ValueError,TypeError,OverflowError,OSError):stamp='н/д'
        direction={'call':'🟢 ↑','put':'🔴 ↓'}.get(row.get('direction'),'н/д')
        outcome=row.get('outcome')
        outcome=outcome.get('outcome') if isinstance(outcome,dict) else outcome
        state={'RESOLVED':'Проверен','PENDING':'Ожидает','REJECTED':'Исключён'}.get(row.get('status'),'н/д')
        values=(str(row.get('asset','н/д')),direction,stamp,_fmt(row.get('ack_latency')),state,
                outcome if isinstance(outcome,str) else 'н/д',str(row.get('reason','')))
        parts.append('<tr>'+''.join('<td>'+escape(v)+'</td>' for v in values)+'</tr>')
    return ''.join(parts)+'</tbody></table>'


def _training(folder, stamp):
    """Read independent results and attempts without freshening an older fit."""
    if stamp is None:
        return None
    path=folder/'learning/candles.json'
    try:
        if path.resolve()!=path or path.stat().st_nlink!=1 or path.stat().st_size>100_000:
            return None
        from .shadow_live import source_key
        d=json.loads(path.read_text(encoding='utf-8-sig'))
        if (d.get('version')!='paper_candle_training_v1' or d.get('mode')!='SHADOW_ONLY'
                or d.get('source_key')!=source_key(folder/'analysis.sqlite3')
                or d.get('eligible_for_live') is not False or d.get('trading_enabled') is not False
                or not health.fresh(d.get('as_of'),stamp,1200)):
            return None
        version=d.get('format_version')
        if version is not None and (type(version) is not int or version not in (1,2)):
            return None
        independent=version==2
        source_available=d.get('source_available') is not False
        if independent:
            identity=health.obj(d.get('source_identity'))
            for name,source in (('analysis',folder/'analysis.sqlite3'),
                                ('evaluation',folder/'shadow/evaluation.sqlite3')):
                try:
                    stat=source.stat()
                except OSError:
                    if not source_available:
                        continue
                    raise
                if source.resolve()!=source or not source.is_file() or stat.st_nlink!=1:
                    return None
                if identity.get(name)!=dict(device=stat.st_dev,inode=stat.st_ino):
                    return None
        runs=health.obj(d.get('runs')) if source_available else {}
        attempts=health.obj(d.get('attempts'))
        states={'not_attempted':'ещё не запускалась', 'trained':'обучение завершено',
                'waiting':'ожидание данных', 'timeout':'превышен лимит времени',
                'error':'ошибка проверки или расчёта', 'stopped':'остановлена'}
        reasons={'MIN_ROWS':'меньше 500 примеров', 'MIN_TIMES':'меньше 30 разных минут',
                 'MIN_TRAINING_ROWS':'мало примеров в обучении',
                 'MIN_CONTROL_ROWS':'мало примеров в контроле',
                 'MIN_TRAINING_TIMES':'мало минут в обучении',
                 'MIN_TRAINING_CLASS':'мало исходов каждого класса в обучении',
                 'CONTROL_CLASSES':'в контроле нужны оба класса'}
        errors={'CANDLE_BUDGET_EXCEEDED':'превышен лимит времени',
                'CANDLE_STOP_REQUESTED':'остановлена', 'CANDLE_DATA_INVALID':'ошибка проверки данных',
                'CANDLE_SOURCE_UNAVAILABLE':'источник данных недоступен'}
        result={}
        for key in ('120_60','120_120','300_60','300_300'):
            r=health.obj(runs.get(key))
            attempt=health.obj(attempts.get(key))
            state=attempt.get('state')
            attempt_at=attempt.get('attempted_at')
            if (not isinstance(state,str) or state not in states or (state!='not_attempted'
                    and (not _number(attempt_at) or not 0<=attempt_at<=stamp))):
                state=None
            text=None
            try:
                as_of=r.get('as_of') if independent else d['as_of']
                if (key!=f"{r['period']}_{r['horizon']}" or r['state'] not in ('waiting','trained')
                        or health.count(r['n']) is None or health.count(r['times']) is None
                        or r['times']>r['n'] or r['minimum_rows']!=500 or r['minimum_times']!=30
                        or not _number(as_of) or not 0<=as_of<=stamp):
                    raise ValueError('Invalid candle result')
                if r['state']=='waiting':
                    text=f"Для обучения собрано {r['n']} примеров, {r['times']} мин входа."
                    codes=r.get('reason_codes')
                    labels=[reasons[c] for c in codes if isinstance(c,str) and c in reasons] if isinstance(codes,list) else []
                    if labels:
                        text+=' Ожидание: '+', '.join(labels)+'.'
                else:
                    if (health.count(r['control']) is None or not 100<=r['control']<r['n']
                            or any(not _number(r[k]) or not 0<=r[k]<=1 for k in ('brier','constant_brier'))):
                        raise ValueError('Invalid candle scores')
                    text=(f"Контроль · {r['control']} исходов. Brier {r['brier']:.5f}, "
                          f"базовая частота {r['constant_brier']:.5f}.")
                if independent:
                    date=datetime.fromtimestamp(as_of,timezone.utc).strftime('%d.%m %H:%M UTC')
                    text+=f' Время результата: {date}.'
                    limit=r.get('sample_limit',r.get('limit'))
                    if type(limit) is int and limit in (2400,6000):
                        text+=f' Ограничение выборки: {limit}.'
                    if not health.fresh(as_of,stamp,1200):
                        text='Устаревший результат. '+text
                    elif state in ('timeout','error','stopped'):
                        text='Сохранён предыдущий результат. '+text
            except (ValueError,TypeError,KeyError,OverflowError,OSError):
                text=None
            if independent:
                text=text or ('Проверенного результата пока нет.' if source_available
                             else 'Источник данных недоступен. Результат не подтверждён.')
                error=attempt.get('error_code')
                status=errors.get(error) if state in ('timeout','error','stopped') and isinstance(error,str) else None
                text+=' Последняя попытка: '+(status or states.get(state,'нет проверенных данных'))+'.'
                if state!='not_attempted' and state is not None:
                    date=datetime.fromtimestamp(attempt_at,timezone.utc).strftime('%d.%m %H:%M UTC')
                    text+=f' Время попытки: {date}.'
            if text:
                result[key]=text
        return result or None
    except (OSError,ValueError,TypeError,AttributeError,RuntimeError,KeyError,OverflowError):
        return None


def frame_panel(learning):
    f=learning.get('forward')
    c=learning.get('capture')
    training=health.obj(learning.get('frame_training'))
    if f is None and not c and not training:
        return ''
    out=['<section><h2>Сравнение свечей · последние 24 часа</h2>']
    if c:
        out.append('<p>'+escape(health.frame_lines({'capture':c})[0])+'</p>')
    if not f:
        out.append('<p>Ожидание свежего отчёта сравнения.</p>')
        if training:
            out.append('<div class="frames">')
            for key in ('120_60','120_120','300_60','300_300'):
                text=training.get(key)
                if not isinstance(text,str):
                    continue
                bar,horizon=[int(x)//60 for x in key.split('_')]
                out.append(f'<article><b>Свеча {bar} мин</b><span>Срок {horizon} мин</span>'
                           '<div class="sub">'+escape(text)+'</div></article>')
            out.append('</div><p class="note">Обучение остаётся диагностикой SHADOW. '
                       'Модели не управляют сигналами и сделками.</p>')
        return ''.join(out)+'</section>'
    out.append('<p class="note">Направление SMA 3/10 по закрытым свечам. Минутные свечи '
               'проверяются на тех же входах и на том же сроке прогноза.</p><div class="frames">')
    for key in ('120_60','120_120','300_60','300_300'):
        r=f['candles'][key]
        n=r['n']
        bar,horizon=[int(x)//60 for x in key.split('_')]
        out.append(f'<article><b>Свеча {bar} мин</b><span>Срок {horizon} мин</span>')
        if n:
            for field,caption in [('wins',f'{bar} мин'),('baseline_wins','1 мин')]:
                successes=r[field]
                pct=100*successes/n
                out.append(f'<div class="bar"><small>{caption}</small><div><i style="width:{pct:.3f}%"></i></div>'
                           f'<small>{successes} из {n}</small></div>')
        else:
            out.append('<p>Нет закрытых прогнозов без ничьих.</p>')
        out.append(f"<div class='sub'>Минут входа {r['minutes']} · Ожидают {r['pending']} · Ничьи {r['ties']}</div>")
        if isinstance(training.get(key),str):
            out.append('<div class="sub">'+escape(training[key])+'</div>')
        out.append(f"<details><summary>Пропуски и исключения · {r['unavailable']+r['abstain']+r['rejected']}</summary>"
                   f"<small>Мало истории {r['unavailable']} · Нет направления {r['abstain']} · Исключено {r['rejected']}</small>"
                   "</details></article>")
    out.append('</div>')
    if training:
        out.append('<p class="note">Для каждой модели нужно от 500 примеров и от 30 разных минут. '
                   'Обучение проверяется отдельно примерно раз в 15 минут на данных за последние 7 суток.</p>')
    out.append('<p class="note">Только проверка направления. Исходы одной минуты могут быть связаны. '
               'Суммировать группы нельзя.</p></section><section><h2>Оценки до исхода · свеча 1 мин</h2>')
    if not f['n']:
        return ''.join(out)+'<p>Ожидаем первые исходы без ничьих.</p></section>'
    out.append('<table><tr><th>Метод</th><th>Без ничьих</th><th>Brier</th>'
               '<th>Основная модель на тех же данных</th><th>Оценок ≥ 65%</th></tr>')
    for name,label in health.FORWARD.items():
        r=f['models'][name]
        cells=[label,str(r['n'])]+[f'{r[k]:.6f}' if r['n'] else '—' for k in ('brier','paired')]+[str(r['at65'])]
        out.append('<tr>'+''.join('<td>'+escape(v)+'</td>' for v in cells)+'</tr>')
    out.append('</table><p class="note">При оценке 50% ошибка Brier равна 0,25. Чем ниже, тем лучше. '
               'Нехватка примеров для отдельной модели уменьшает её выборку. Порог показан без учёта выплаты.</p></section>')
    return ''.join(out)


def health_panel(doc):
    if not doc:
        return ''
    quotes, tg = doc['quotes'], doc['telegram']
    admission = doc['selection'] or {}
    day = doc['signals'].get('24h', {})
    cards = [('Свежие цены', health.fmt(quotes['fresh_assets'])+' / '+health.fmt(quotes['available'])),
             ('Допущено новых серий', health.fmt(admission.get('admitted'))+' из '+health.fmt(admission.get('tested'))),
             ('Прогнозы за 24 часа', health.fmt(day.get('total'))),
             ('Сообщения без прогноза', health.fmt(tg.get('sent_without_prediction_24h')))]
    out = ['<div class="summary">']
    for label, amount in cards:
        out.append('<div><small>'+label+'</small><strong>'+escape(amount)+'</strong></div>')
    out.append('</div><section><h2>Проверка сигналов</h2>')
    for line in health.describe(doc)[2:3]+health.describe(doc)[5:]:
        if line:
            out.append('<p>'+escape(line)+'</p>')
    out.append('</section>'+frame_panel(doc['learning'])+'<section><h2>Проверка моделей · SHADOW</h2>')
    learning = doc['learning']
    for line in health.model_lines(dict(learning,forward=None,capture=None))[2:4]:
        if line:
            out.append('<p class="note">'+escape(line)+'</p>')
    exposure=learning.get('holdout_exposure')
    if exposure:
        text=(f"Временной охват: {exposure['rows']} строк, {exposure['joint_minutes']} разных минут, "
              f"{exposure['joint_utc_hours']} UTC-часов, {exposure['joint_utc_days']} UTC-дней. "
              'Эффективный размер независимой выборки не оценён.')
        out.append('<p class="note">'+escape(text)+'</p>')
    for field,title in [('comparison_holdout','Контрольная выборка'),
                        ('comparison_later','После регистрации · пересчёт'),
                        ('previous_comparison','Предыдущая версия перед сменой')]:
        row = learning['quality'].get(field)
        if not row:
            continue
        out.append('<h3>'+title+' · '+str(row['n'])+' исходов</h3>')
        if not row['n']:
            out.append('<p>Ожидаем проверенные исходы.</p>')
            continue
        out.append('<table><tr><th>Метод</th><th>Brier</th><th>Log loss</th><th>Отобрано</th></tr>')
        for name,label in health.TRACKS.items():
            r = row['models'][name]
            cells = [label]+[f'{r[k]:.6f}' if _number(r[k]) else 'н/д' for k in ('brier','log_loss')]
            cells.append(health.fmt(r['selected_n']))
            out.append('<tr>'+''.join('<td>'+escape(cell)+'</td>' for cell in cells)+'</tr>')
        out.append('</table>')
    if not learning['quality']:
        out.append('<p>Сравнение появится после успешного обучения новой версии.</p>')
    out.append('<p class="note">Для обеих ошибок меньшее значение лучше. Модели сравниваются на одних и тех же проверенных исходах. '
               'Проверка после регистрации использует уже известные исходы. Она не доказывает своевременную доставку сигнала.</p></section>')
    return ''.join(out)


def execution_panel(execution):
    if not isinstance(execution,dict):return ''
    labels={'running':'Процесс ограниченной DEMO-сессии подтверждён',
            'expired':'Срок DEMO-сессии истёк','stopped':'Процесс DEMO-исполнителя не работает',
            'stale':'Статус DEMO устарел','unverified':'Состояние DEMO не подтверждено',
            'disabled':'DEMO-исполнитель выключен','not_configured':'DEMO-сессия не настроена',
            'waiting_account':'Ожидается подтверждение DEMO-счёта','halted':'DEMO остановлен проверками',
            'failed':'Ошибка DEMO-исполнителя','auth_required':'Нужна новая DEMO-авторизация',
            'finished':'DEMO-сессия завершена'}
    state=execution.get('state')
    text=labels.get(state,'Состояние DEMO не подтверждено')
    return ('<section><h2>Отдельный DEMO-исполнитель</h2><p>'+escape(text)+
            '</p><p class="note">Статус процесса не означает совершённые сделки. '
            'Панель не разрешает заявки и не продлевает сессию.</p></section>')


def render(delivered, strategies, *, at_utc='', diagnostics=None, execution=None):
    delivered = delivered if isinstance(delivered,dict) else {}
    strategies = strategies if isinstance(strategies,dict) else {}
    periods = delivered.get('windows',{})
    periods = periods if isinstance(periods,dict) else {}
    rules = strategies.get('strategies',{})
    rules = rules if isinstance(rules,dict) else {}
    series = [(str(name),row.get('equity_curve',[])) for name,row in rules.items() if isinstance(row,dict)]
    tg_curve = delivered.get('equity_curve',[])
    return ('<!doctype html><html lang="ru"><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        '<title>SignalDesk — результаты и просадка</title>'
        '<style>body{font:16px/1.48 system-ui;margin:24px auto;max-width:1100px;padding:0 16px;color:#132c43;background:#f0f5f8;overflow-wrap:anywhere}'
        'h1,h2,h3{line-height:1.2}h1{font-size:clamp(25px,4vw,36px)}h2{font-size:22px;margin-top:3px}p{margin:8px 0}'
        '.summary{display:grid;grid-template-columns:repeat(auto-fit,minmax(205px,1fr));gap:10px;margin-top:20px}'
        '.summary div{background:#123752;color:white;border-radius:12px;padding:15px 18px}.summary strong{display:block;font-size:25px}'
        '.summary small{color:#aee8dd}.summary div:nth-child(2){background:#106657}td{font-variant-numeric:tabular-nums}'
        'section{background:white;padding:18px;border:1px solid #e2e8f0;border-radius:12px;margin:18px 0}'
        'svg{width:100%;height:auto}table{border-collapse:collapse;font-size:14px;display:block;overflow-x:auto}'
        'th,td{padding:10px;border-bottom:1px solid #e2e8f0;text-align:right}th:first-child,td:first-child{text-align:left}'
        '.frames{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(345px,100%),1fr));gap:12px;margin:18px 0}'
        '.frames article{background:#f3f7fa;border-radius:10px;padding:16px;min-width:0}'
        '.frames span{float:right;color:#07695e;font-size:14px}.frames details{font-size:14px;color:#0b6159;margin-top:8px}'
        '.frames summary{cursor:pointer}.sub{color:#465c71;font-size:14px;margin-top:8px}'
        '.bar{display:grid;grid-template-columns:44px 1fr auto;align-items:center;gap:8px;font-variant-numeric:tabular-nums;margin:10px 0}'
        '.bar div{height:8px;border-radius:6px;overflow:hidden;background:#d9e3ec}.bar i{display:block;height:100%;background:#087567}'
        '.bar+.bar i{background:#64829c}th,td{overflow-wrap:normal;word-break:normal;white-space:nowrap}'
        '@media(max-width:520px){body{padding:0 10px}section{padding:14px}.frames article{padding:12px}.summary{grid-template-columns:1fr 1fr}'
        '.summary div{padding:10px}.summary strong{font-size:18px}.summary small{font-size:12px}th,td{padding:8px}h2{font-size:20px}}'
        '.empty{padding:20px;background:#f1f5f9}.note{line-height:1.55;color:#475569}</style>'
        '<h1>Результаты сигналов и просадка</h1><p>'+escape(str(at_utc))+'</p>'
        '<p class="note">Единичная ставка на каждый подтверждённый прогноз; фактическая выплата учтена. '
        'Это условный результат, не баланс счёта. Дополнительные издержки и ограничения капитала не моделировались. '
        'Одновременные экспирации сложены; прореживание графика не меняет полную максимальную просадку.</p>'
        +execution_panel(execution)+health_panel(diagnostics)
        +'<section><h2>Подтверждённые Telegram-сигналы</h2>'
        '<p>Подтверждение API означает принятие сообщения Telegram, не прочтение на телефоне. '
        'Исход считается от цены формирования прогноза, не от фактического входа пользователя. '
        'Неизвестные отправки, отклонённые исходы и PAPER-квитанции не превращаются в успешные доставки.</p>'
        +_table([(str(k),v) for k,v in periods.items()])
        +recent_table(delivered.get('recent_signals'))
        +'<h3>Накопленный результат</h3>'+chart([('Telegram',tg_curve)],'cumulative_units')
        +'<h3>Просадка</h3>'+chart([('Telegram',tg_curve)],'drawdown_units')+'</section>'
        '<section><h2>Пять замороженных стратегий — отдельный PAPER-эксперимент</h2>'
        '<p>Одинаковые записанные до исхода возможности, вход и выплата. Пропуск стратегии — нулевой результат '
        'на возможности, а не выигрыш. Результаты не выбирают стратегию автоматически.</p>'
        +_table(list(rules.items()))+'<h3>Накопленный результат</h3>'+chart(series,'cumulative_units')
        +'<h3>Просадка</h3>'+chart(series,'drawdown_units')+'</section></html>')


def write_dashboard(folder, snapshot):
    path = Path(folder)/'operations'/'signals.html'
    diagnostics=snapshot.get('health')
    if diagnostics and isinstance(diagnostics.get('learning'),dict):
        extra=_training(Path(folder).resolve(),health.moment(snapshot.get('at_utc')))
        diagnostics=dict(diagnostics,learning=dict(diagnostics['learning'],frame_training=extra))
    _atomic_write(path,render(snapshot.get('telegram_evaluation'),snapshot.get('strategy_comparison'),
                             at_utc=snapshot.get('at_utc',''),diagnostics=diagnostics,
                             execution=snapshot.get('demo_execution')))
    return path
