"""User-controlled OpenAI analysis. All SQLite/Tk work stays on the UI thread."""
from __future__ import annotations

import os
import queue
import threading
import tkinter as tk
from pathlib import Path
from tkinter import filedialog, messagebox, ttk
from tkinter.scrolledtext import ScrolledText

from .analysis import (
    AnalysisError, analyze_snapshot, build_local_report, gather_snapshot,
    snapshot_fingerprint,
)
from .credentials import delete_api_key, load_api_key, save_api_key
from .errors import exception_code, record_error


# Closing a window does not cancel an already submitted HTTP request. Keep the
# limit process-wide so reopening a window cannot create overlapping paid calls.
_NETWORK_REQUEST_LOCK = threading.Lock()


class AnalysisWindow(tk.Toplevel):
    def __init__(self, parent, db, selected_asset):
        super().__init__(parent)
        self.title('Signal Desk — анализ OpenAI')
        self.geometry('900x760')
        self.minsize(680, 580)
        self.configure(bg='#0b0d10')
        self.db = db
        self.selected_asset = selected_asset
        self._closed = False
        self._busy = False
        self._auto_job = None
        self._poll_job = None
        self._last_success = None
        self._snapshot = None
        self._analysis_text = ''
        self._analysis_model = ''
        self._error_message = ''
        self._results = queue.Queue()
        self.api_key = tk.StringVar(value=os.environ.get('OPENAI_API_KEY', ''))
        self.model = tk.StringVar(value='gpt-4.1-mini')
        self.interval = tk.StringVar(value='10')
        self.automatic = tk.BooleanVar(value=False)
        self.status = tk.StringVar(value='Запросы не отправлялись. Автоанализ выключен.')
        key_error_message = ''
        if not self.api_key.get() and os.name == 'nt':
            try:
                self.api_key.set(load_api_key() or '')
            except Exception as exc:
                key_error_message = record_error('SD-KEY-001', exc)
        self._build()
        self.protocol('WM_DELETE_WINDOW', self.close)
        self._poll_job = self.after(200, self._poll_results)
        self.preview()
        if key_error_message:
            self._display_error('SD-KEY-001', message=key_error_message)

    def _build(self):
        frame = ttk.Frame(self, padding=12)
        frame.pack(fill='both', expand=True)
        ttk.Label(
            frame, wraplength=820, justify='left',
            text=(
                'OpenAI API оплачивается отдельно от подписки ChatGPT. По вашему действию '
                'в OpenAI отправляются данные выбранного актива: до 120 котировок, '
                '20 прогнозов, 20 PAPER-сделок и 20 новостей. Это исторические CSV, '
                'а не текущие данные рынка. Анализ не исполняет команды на ПК.'
            ),
        ).pack(fill='x', pady=(0, 10))
        keyrow = ttk.Frame(frame)
        keyrow.pack(fill='x')
        ttk.Label(keyrow, text='API-ключ:').pack(side='left')
        ttk.Entry(keyrow, textvariable=self.api_key, show='*').pack(
            side='left', fill='x', expand=True, padx=8,
        )
        ttk.Button(keyrow, text='Сохранить в Windows', command=self.save_key).pack(side='left')
        ttk.Button(keyrow, text='Удалить ключ', command=self.forget_key).pack(side='left', padx=(5, 0))
        ttk.Label(
            frame, wraplength=820,
            text='Ключ остаётся в памяти. «Сохранить» помещает его в Диспетчер учётных данных Windows.',
        ).pack(anchor='w', pady=5)
        options = ttk.Frame(frame)
        options.pack(fill='x', pady=5)
        ttk.Label(options, text='Модель:').pack(side='left')
        ttk.Entry(options, textvariable=self.model, width=25).pack(side='left', padx=6)
        ttk.Label(options, text='Интервал, минут (5–1440):').pack(side='left', padx=(12, 0))
        ttk.Entry(options, textvariable=self.interval, width=6).pack(side='left', padx=6)
        ttk.Checkbutton(
            frame, text='Автоанализ новых данных выбранного актива через OpenAI API',
            variable=self.automatic, command=self._toggle_automatic,
        ).pack(anchor='w', pady=5)
        buttons = ttk.Frame(frame)
        buttons.pack(fill='x', pady=8)
        ttk.Button(buttons, text='Предпросмотр данных (локально)', command=self.preview).pack(side='left')
        self.analyze_button = ttk.Button(
            buttons, text='Отправить в OpenAI и проанализировать',
            command=self.analyze_once,
        )
        self.analyze_button.pack(side='left', padx=6)
        ttk.Button(buttons, text='Сохранить отчёт', command=self.export_report).pack(side='left')
        self.output = ScrolledText(
            frame, wrap='word', state='disabled', bg='#16191d', fg='#f5f5f7',
            insertbackground='#f5f5f7', selectbackground='#215a3c',
            relief='flat', font=('Segoe UI', 10),
        )
        self.output.pack(fill='both', expand=True, pady=8)
        ttk.Label(frame, textvariable=self.status, wraplength=820).pack(fill='x')
        ttk.Label(
            frame, wraplength=820,
            text=(
                'Автоанализ работает, пока это окно открыто, и не загружает новые котировки. '
                'Нет новых данных — нет запроса. Остановка не отменяет уже отправленный запрос. '
                'Лимиты расходов задайте в своём проекте OpenAI.'
            ),
        ).pack(fill='x', pady=(8, 0))

    def _render_report(self):
        text = build_local_report(self._snapshot) if self._snapshot else 'Нет данных.'
        if self._analysis_text:
            text = (
                'АНАЛИЗ OPENAI\nМодель: ' + self._analysis_model + '\n\n'
                + self._analysis_text + '\n\nЛОКАЛЬНЫЕ ДАННЫЕ\n\n' + text
            )
        if self._error_message:
            text = self._error_message + '\n\n' + text
        self._set_output(text)

    def _set_output(self, text):
        self.output.configure(state='normal')
        self.output.delete('1.0', 'end')
        self.output.insert('1.0', text)
        self.output.configure(state='disabled')

    def _display_error(self, code, exc=None, *, message=None):
        # Messages from a worker are already catalogued and logged there.
        text = message if message is not None else record_error(code, exc)
        self._error_message = text
        self.status.set(text)
        try:
            self._render_report()
        except Exception:
            # A broken snapshot/report must not hide the section's error code.
            self._set_output(text)
        return text

    def preview(self):
        if self._busy:
            self.status.set('Дождитесь завершения отправленного запроса.')
            return
        try:
            self._snapshot = gather_snapshot(self.db, self.selected_asset())
            self._analysis_text = ''
            self._error_message = ''
            self._render_report()
        except Exception as exc:
            self._display_error('SD-REPORT-001', exc)

    def save_key(self):
        try:
            save_api_key(self.api_key.get())
        except Exception as exc:
            messagebox.showerror('API-ключ', self._display_error('SD-KEY-002', exc), parent=self)
        else:
            self.status.set('Ключ сохранён в Диспетчере учётных данных текущего пользователя Windows.')

    def forget_key(self):
        self.api_key.set('')
        self.automatic.set(False)
        self._cancel_automatic()
        try:
            delete_api_key()
        except Exception as exc:
            messagebox.showerror('API-ключ', self._display_error('SD-KEY-003', exc), parent=self)
            return
        self.status.set('Сохранённый ключ удалён, поле очищено. Переменная OPENAI_API_KEY не изменена.')

    def _period_ms(self):
        try:
            minutes = int(self.interval.get())
        except ValueError as exc:
            raise ValueError('Интервал должен быть целым числом от 5 до 1440 минут.') from exc
        if not 5 <= minutes <= 1440:
            raise ValueError('Интервал должен быть от 5 до 1440 минут.')
        return minutes * 60 * 1000

    def _cancel_automatic(self):
        if self._auto_job is not None:
            self.after_cancel(self._auto_job)
            self._auto_job = None

    def _toggle_automatic(self):
        self._cancel_automatic()
        if self.automatic.get():
            try:
                self._period_ms()
            except ValueError as exc:
                self._stop_with_error('SD-AUTO-001', exc)
                messagebox.showerror('Автоанализ', self._error_message, parent=self)
                return
            self._automatic_tick()
        else:
            self.status.set('Автоанализ выключен.')

    def _automatic_tick(self):
        self._auto_job = None
        if self._closed or not self.automatic.get():
            return
        if not self._busy:
            self._request_analysis(automatic=True)
        if self.automatic.get():
            try:
                delay = self._period_ms()
            except ValueError as exc:
                self._stop_with_error('SD-AUTO-001', exc)
            else:
                self._auto_job = self.after(delay, self._automatic_tick)

    def analyze_once(self):
        self._request_analysis(automatic=False)

    def _request_analysis(self, automatic=False):
        if self._busy:
            self.status.set('Запрос уже выполняется.')
            return
        key = self.api_key.get().strip()
        model = self.model.get().strip()
        if not key or '\r' in key or '\n' in key or not model:
            self._stop_with_error('SD-API-001')
            return
        try:
            snapshot = gather_snapshot(self.db, self.selected_asset())
            if not snapshot.get('quotes'):
                self._stop_with_error('SD-REPORT-001')
                return
            token = (snapshot_fingerprint(snapshot), model)
        except Exception as exc:
            self._stop_with_error('SD-REPORT-001', exc)
            return
        if automatic and token == self._last_success:
            self.status.set('Данные и модель не изменились — запрос не отправлен.')
            return
        if not _NETWORK_REQUEST_LOCK.acquire(blocking=False):
            self.status.set('Ранее отправленный запрос ещё выполняется. Новый запрос не отправлен.')
            return
        self._snapshot = snapshot
        self._analysis_text = ''
        self._error_message = ''
        try:
            self._render_report()
        except Exception as exc:
            _NETWORK_REQUEST_LOCK.release()
            self._stop_with_error('SD-REPORT-001', exc)
            return
        self._busy = True
        self.analyze_button.configure(state='disabled')
        self.status.set('Отправлен запрос в OpenAI. Ожидание ответа…')

        def worker():
            try:
                result = analyze_snapshot(snapshot, key, model=model)
                self._results.put((True, result, token, model, None))
            except AnalysisError as exc:
                code = exception_code(exc, 'SD-API-500')
                self._results.put((False, record_error(code, exc), token, model, code))
            except ValueError as exc:
                code = 'SD-API-001'
                self._results.put((False, record_error(code, exc), token, model, code))
            except Exception as exc:
                code = 'SD-API-500'
                self._results.put((False, record_error(code, exc), token, model, code))
            finally:
                _NETWORK_REQUEST_LOCK.release()

        try:
            threading.Thread(target=worker, daemon=True, name='signaldesk-openai').start()
        except Exception as exc:
            _NETWORK_REQUEST_LOCK.release()
            self._busy = False
            self.analyze_button.configure(state='normal')
            self._stop_with_error('SD-API-500', exc)

    def _stop_with_error(self, code, exc=None, *, message=None):
        self.automatic.set(False)
        self._cancel_automatic()
        text = self._display_error(code, exc, message=message)
        self.status.set(text + ' Автоанализ выключен.')

    def _poll_results(self):
        self._poll_job = None
        if self._closed:
            return
        try:
            success, message, token, model, code = self._results.get_nowait()
        except queue.Empty:
            pass
        else:
            self._busy = False
            self.analyze_button.configure(state='normal')
            if success:
                self._last_success = token
                self._analysis_text = message
                self._analysis_model = model
                self._error_message = ''
                try:
                    self._render_report()
                except Exception as exc:
                    self._stop_with_error('SD-REPORT-001', exc)
                else:
                    self.status.set('Анализ получен. Это вывод модели по переданным историческим данным.')
            else:
                self._stop_with_error(code, message=message)
        self._poll_job = self.after(200, self._poll_results)

    def export_report(self):
        if not self._snapshot:
            self._display_error('SD-REPORT-001')
            return
        filename = filedialog.asksaveasfilename(
            parent=self, title='Сохранить отчёт', defaultextension='.txt',
            initialfile='SignalDesk_analysis.txt', filetypes=[('Текстовый отчёт', '*.txt')],
        )
        if filename:
            try:
                Path(filename).write_text(self.output.get('1.0', 'end-1c'), encoding='utf-8')
            except OSError as exc:
                messagebox.showerror('Отчёт', self._display_error('SD-REPORT-002', exc), parent=self)
            else:
                self.status.set('Отчёт сохранён. API-ключ в отчёт не включается.')

    def close(self):
        self._closed = True
        self.automatic.set(False)
        self._cancel_automatic()
        if self._poll_job is not None:
            self.after_cancel(self._poll_job)
        self.api_key.set('')
        self.destroy()
