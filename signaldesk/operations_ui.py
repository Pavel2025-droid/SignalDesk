"""Local live status window; bounded JSON reads only, no network or SQL."""
from __future__ import annotations

from pathlib import Path
import tkinter as tk
from tkinter import ttk
from tkinter.scrolledtext import ScrolledText

from .operations import _read,snapshot
from .telegram_notify import data_folder

LABELS={'quotes':'Котировки','telegram':'Telegram','calendar':'Календарь',
        'learning':'Обучение','archive':'Архивный аудит','evaluation':'Проверка прогнозов','capture':'Запись до исхода'}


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
    ops=['ВОССТАНОВЛЕНИЕ', 'Автозапуск: '+str(task.get('state','не настроен')),
        'Запускается после входа текущего пользователя в Windows; проверка каждые 5 минут.',
        'После сна или потери соединения может потребоваться новая DEMO-сессия.','', 'ТРЕБУЕТ ВНИМАНИЯ']
    issues=value.get('issues',[])
    ops.extend(str(item.get('service',''))+': '+str(item.get('reason','')) for item in issues if isinstance(item,dict))
    if not issues:ops.append('Свежие статусы всех компонентов; ошибок не обнаружено.')
    return dict(models='\n'.join(models),archive='\n'.join(audit),operations='\n'.join(ops))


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
        self.table=ttk.Treeview(self,columns=('state','age','health'),show='tree headings',height=7)
        self.table.heading('#0',text='Компонент');self.table.column('#0',width=210)
        for key,title,width in (('state','Состояние',260),('age','Возраст статуса, с',160),('health','Проверка',140)):
            self.table.heading(key,text=title);self.table.column(key,width=width)
        self.table.pack(fill='x',padx=10,pady=5)
        book=ttk.Notebook(self);book.pack(fill='both',expand=True,padx=10,pady=8)
        self.panels={}
        for key,title in (('models','Модели и калибровка'),('archive','Качество архива'),('operations','Сбои и восстановление')):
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
