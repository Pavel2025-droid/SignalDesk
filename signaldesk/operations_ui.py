"""Local live status window; bounded JSON reads only, no network or SQL."""
from __future__ import annotations

from pathlib import Path
import os
import tkinter as tk
from tkinter import ttk, messagebox
from tkinter.scrolledtext import ScrolledText

from . import health
from .operations import _read,snapshot
from .telegram_notify import data_folder

LABELS={'quotes':'Котировки','telegram':'Telegram','calendar':'Календарь',
        'learning':'Обучение','archive':'Архивный аудит','evaluation':'Проверка прогнозов','capture':'Запись до исхода',
        'telegram_analytics':'Результаты Telegram','strategies':'Пять стратегий','control':'Команды с телефона'}


def _n(value):
    return 'н/д' if value is None else str(round(value,5)) if type(value) in (int,float) else str(value)


def describe(value):
    services=value.get('services',{})
    learning=services.get('learning',{}).get('details',{})
    data=learning.get('collection',{})
    models=['ОБУЧЕНИЕ',f"Чистых исходов: {_n(data.get('total_valid'))}",
        f"Версий обучено: {_n(learning.get('successful_fits'))}",
        f"Новых исходов после обучения: {_n(learning.get('new_verified_since_fit'))}",
        'Модели исследовательские, автоматический допуск к торговле выключен.','','ПРОГНОЗЫ, ЗАПИСАННЫЕ ДО ИСХОДА']
    evaluation=value.get('evaluation',{})
    coverage=evaluation.get('coverage',{})
    models.append('Учтено записей: '+_n(coverage.get('total')))
    for window,row in evaluation.get('windows',{}).items():
        same=row.get('same_model_selected_receipts',{})
        models.extend(['',str(window),f"Оценено: {_n(row.get('n'))}; отобрано моделью: {_n(row.get('selected_n'))}",
            'Средний результат на единичную ставку, одинаковая выборка:',
            '  Модель/SMA: '+_n(same.get('sma_unit_ev')),
            '  Предыдущая свеча: '+_n(same.get('previous_candle_unit_ev')),
            '  Случайное направление: '+_n(same.get('random_direction_unit_ev')),
            'Ошибка вероятности Brier: '+_n(row.get('brier'))])
    models.extend(['','Это расчёт PAPER-прогнозов, не прибыль брокерского счёта.',
        'Калибровочные корзины и разрезы: отдельный отчёт shadow/report.md и metrics.json.'])
    archive=services.get('archive',{}).get('details',{})
    audit=['АРХИВ', 'Состояние: '+str(archive.get('state','нет данных')),
        'Обработано зафиксированных записей: '+_n(archive.get('processed_frozen')),
        'Всего в зафиксированном диапазоне: '+_n(archive.get('frozen_total')),
        'Продолжение после перезапуска: с сохранённого курсора.','', 'Причины результатов:']
    reasons=archive.get('reason_counts',{})
    if isinstance(reasons,dict):audit.extend(str(k)+': '+_n(v) for k,v in sorted(reasons.items()))
    audit.extend(['','Разметка исходов и независимый пересчёт показываются отдельно.',
        'Исключённые записи не считаются проигрышами и не пропадают из знаменателя.'])
    task=value.get('task_registration',{})
    execution=value.get('demo_execution',{})
    ops=['ВОССТАНОВЛЕНИЕ', 'Автозапуск: '+str(task.get('state','не настроен')),
        'Запускается после входа текущего пользователя в Windows; проверка каждые 5 минут.',
        'После сна или потери соединения может потребоваться новая DEMO-сессия.','',
        'ОТДЕЛЬНЫЙ DEMO-ИСПОЛНИТЕЛЬ',
        'Состояние: '+str(execution.get('state','не проверено')),
        'Причина: '+str(execution.get('reason','н/д')),
        'Запрошен запуск: '+str(execution.get('requested_enabled','н/д')),
        'Сейчас работает и подтвердил DEMO: '+str(execution.get('active',False)),
        'Отметка включения в файле сама по себе не подтверждает работающий процесс.',
        'Аналитическое восстановление не продлевает срок DEMO-исполнителя.','', 'ТРЕБУЕТ ВНИМАНИЯ']
    issues=value.get('issues',[])
    ops.extend(str(item.get('service',''))+': '+str(item.get('reason','')) for item in issues if isinstance(item,dict))
    if not issues:ops.append('Свежие статусы всех компонентов; ошибок не обнаружено.')
    delivered=value.get('telegram_evaluation',{})
    delivered=delivered if isinstance(delivered,dict) else {}
    telegram=['ПОДТВЕРЖДЁННЫЕ TELEGRAM-СИГНАЛЫ',
        'Приём API Telegram не означает прочтение сообщения на телефоне.',
        'Исход считается от цены формирования сигнала, не фактической цены вашего входа.','']
    windows=delivered.get('windows',{})
    for window,row in windows.items() if isinstance(windows,dict) else []:
        if not isinstance(row,dict):continue
        telegram.extend([str(window),f"Исходы: {_n(row.get('n'))}; WIN: {_n(row.get('wins'))}; LOSS: {_n(row.get('losses'))}; TIE: {_n(row.get('ties'))}",
            'EV на единицу ставки: '+_n(row.get('unit_ev')),
            'Максимальная условная просадка: '+_n(row.get('max_drawdown_units',row.get('max_drawdown'))),''])
    telegram.append('Доставка, пропуски и задержки: '+str(delivered.get('coverage',{})))
    telegram.append('Паузы: '+str(delivered.get('guards',delivered.get('pauses',{}))))
    telegram.append('График результата и просадки доступен по кнопке «Графики».')
    telegram.extend(['','ПОСЛЕДНИЕ ПОДТВЕРЖДЁННЫЕ ОТПРАВКИ:'])
    recent=delivered.get('recent_signals',[])
    for row in recent[:20] if isinstance(recent,list) else []:
        if not isinstance(row,dict):continue
        direction={'call':'🟢 ↑','put':'🔴 ↓'}.get(row.get('direction'),'н/д')
        outcome=row.get('outcome');outcome=outcome.get('outcome') if isinstance(outcome,dict) else outcome
        telegram.append(str(row.get('asset','н/д'))+' '+direction+' · '+str(row.get('status','н/д'))+
            ' · '+str(outcome or 'н/д')+' · формирование→ACK '+_n(row.get('ack_latency'))+' с')
    laboratory=value.get('strategy_comparison',{})
    laboratory=laboratory if isinstance(laboratory,dict) else {}
    comparison=['ПЯТЬ ЗАМОРОЖЕННЫХ СТРАТЕГИЙ — PAPER',
        'Одинаковые записанные до исхода возможности; пропуск — не выигрыш.',
        'Стратегия не выбирается автоматически.','']
    rules=laboratory.get('strategies',{})
    for name,row in rules.items() if isinstance(rules,dict) else []:
        if not isinstance(row,dict):continue
        comparison.extend([str(name),
            'Возможности: '+_n(row.get('n_opportunities'))+'; прогнозы: '+_n(row.get('n_trades')),
            'EV на прогноз: '+_n(row.get('unit_ev',row.get('trade_ev',row.get('trade_unit_ev')))),
            'EV на возможность: '+_n(row.get('opportunity_unit_ev',row.get('opportunity_ev'))),''])
    doc=value.get('health')
    details=health.describe(doc)
    if doc:
        details+=health.model_lines(doc['learning'])
    return dict(health='\n'.join(details),models='\n'.join(models),archive='\n'.join(audit),operations='\n'.join(ops),
                telegram='\n'.join(telegram),strategies='\n'.join(comparison))


def current_snapshot(root=None):
    root=Path(root or data_folder()).resolve()
    pointer=_read(root/'active_analysis_session.json')
    try:
        folder=Path(pointer['folder']).resolve()
        if not folder.is_relative_to(root/'analysis'):raise ValueError('Outside source root')
    except (KeyError,TypeError,ValueError,OSError):
        return dict(state='unavailable',issues=[dict(reason='Нет активной папки аналитики')],services={})
    return snapshot(folder,root)


class OperationsWindow(tk.Toplevel):
    def __init__(self,parent):
        super().__init__(parent)
        self.title('SignalDesk — состояние проекта')
        self.geometry('1000x720');self.minsize(720,520)
        self._job=None;self._closed=False
        top=ttk.Frame(self,padding=10);top.pack(fill='x')
        self.status=tk.StringVar(value='Чтение локальных статусов…')
        ttk.Label(top,textvariable=self.status,wraplength=950).pack(side='left',fill='x',expand=True)
        ttk.Button(top,text='Обновить',command=self.refresh).pack(side='right')
        ttk.Button(top,text='Графики',command=self.open_charts).pack(side='right',padx=5)
        self.table=ttk.Treeview(self,columns=('state','age','health'),show='tree headings',height=7)
        self.table.heading('#0',text='Компонент');self.table.column('#0',width=210)
        for key,title,width in (('state','Состояние',260),('age','Возраст статуса, с',160),('health','Проверка',140)):
            self.table.heading(key,text=title);self.table.column(key,width=width)
        self.table.pack(fill='x',padx=10,pady=5)
        book=ttk.Notebook(self);book.pack(fill='both',expand=True,padx=10,pady=8)
        self.panels={}
        for key,title in (('health','Почему нет сигналов'),('telegram','Результаты Telegram'),('strategies','Сравнение стратегий'),
                          ('models','Модели и калибровка'),('archive','Качество архива'),('operations','Сбои и восстановление')):
            frame=ttk.Frame(book);book.add(frame,text=title)
            text=ScrolledText(frame,wrap='word',font=('Consolas',10));text.pack(fill='both',expand=True)
            self.panels[key]=text
        ttk.Label(self,text='Исследовательский режим. Панель не открывает сделки и не меняет параметры моделей.',padding=8).pack(fill='x')
        self.protocol('WM_DELETE_WINDOW',self.close)
        self.refresh()

    def refresh(self):
        if self._closed:return
        if self._job is not None:
            self.after_cancel(self._job);self._job=None
        value=current_snapshot()
        self.status.set('Локальные данные: '+str(value.get('at_utc','нет активной сессии'))+' · '+str(value.get('state')))
        for item in self.table.get_children():self.table.delete(item)
        services=value.get('services',{})
        for name,label in LABELS.items():
            item=services.get(name,{})
            age=item.get('age_seconds');age='н/д' if age is None else str(round(age,1))
            self.table.insert('',tk.END,text=label,values=(item.get('state','нет данных'),age,
                'OK' if item.get('healthy') else 'Требует внимания'))
        panels=describe(value)
        for key,data in panels.items():
            text=self.panels[key];text.configure(state='normal');text.delete('1.0',tk.END)
            text.insert('1.0',data[:150000]);text.configure(state='disabled')
        self._job=self.after(3000,self.refresh)

    def close(self):
        self._closed=True
        if self._job is not None:
            self.after_cancel(self._job);self._job=None
        self.destroy()

    def open_charts(self):
        root=Path(data_folder()).resolve()
        try:
            folder=Path(_read(root/'active_analysis_session.json')['folder']).resolve()
            if not folder.is_relative_to(root/'analysis'):raise ValueError('Outside source root')
            path=folder/'operations/signals.html'
            if not path.is_file():raise OSError('Not ready')
            os.startfile(path)
        except (KeyError,TypeError,ValueError,OSError):
            messagebox.showinfo('SignalDesk','График ещё не подготовлен. Дождитесь следующего обновления аналитики.',parent=self)
