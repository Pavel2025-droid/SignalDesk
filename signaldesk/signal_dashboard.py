"""Local, self-contained result charts. No network, order or credential API."""
from __future__ import annotations

from datetime import datetime, timezone
from html import escape
import math
from pathlib import Path

from .night_report import _atomic_write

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


def render(delivered, strategies, *, at_utc=''):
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
        '<style>body{font:16px system-ui;margin:24px auto;max-width:1100px;padding:0 16px;color:#0f172a;background:#f8fafc}'
        'section{background:white;padding:18px;border:1px solid #e2e8f0;border-radius:12px;margin:18px 0}'
        'svg{width:100%;height:auto}table{border-collapse:collapse;font-size:14px;display:block;overflow-x:auto}'
        'th,td{padding:10px;border-bottom:1px solid #e2e8f0;text-align:right}th:first-child,td:first-child{text-align:left}'
        '.empty{padding:20px;background:#f1f5f9}.note{line-height:1.55;color:#475569}</style>'
        '<h1>Результаты сигналов и просадка</h1><p>'+escape(str(at_utc))+'</p>'
        '<p class="note">Единичная ставка на каждый подтверждённый прогноз; фактическая выплата учтена. '
        'Это условный результат, не баланс счёта. Дополнительные издержки и ограничения капитала не моделировались. '
        'Одновременные экспирации сложены; прореживание графика не меняет полную максимальную просадку.</p>'
        '<section><h2>Подтверждённые Telegram-сигналы</h2>'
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
    _atomic_write(path,render(snapshot.get('telegram_evaluation'),snapshot.get('strategy_comparison'),
                             at_utc=snapshot.get('at_utc','')))
    return path
