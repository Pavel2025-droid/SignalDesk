"""Windows-friendly desktop UI with an isolated read-only market feed."""
import math
import os
import sqlite3
import time
import queue
import tkinter as tk
from datetime import datetime, timezone
from pathlib import Path
from tkinter import filedialog, messagebox, ttk
from tkinter.scrolledtext import ScrolledText

from . import __version__, core
from .assistant_ui import AnalysisWindow
from .chart import aggregate_candles, close_average
from .errors import read_error_log, record_error
from .live_store import LiveStore, LIVE_PREFIX, live_asset, feed_is_fresh
from .instance import InstanceLock


BG = '#0b0d10'
CARD = '#222426'
BORDER = '#303437'
TEXT = '#f5f5f7'
MUTED = '#a6a8ad'
GREEN = '#30c76f'
RED = '#ff6262'
ORANGE = '#edb353'


class App(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title(f'Signal Desk {__version__} — все активы Pocket Option DEMO')
        self.geometry('1280x820')
        self.minsize(1100, 720)
        self.configure(bg=BG)
        self._instance = None
        try:
            self._configure_style()
        except Exception as exc:
            self._raise_startup_error('SD-UI-001', exc)
        try:
            data_dir = Path(os.getenv('LOCALAPPDATA') or Path.home()) / 'SignalDesk2_3'
            data_dir.mkdir(parents=True, exist_ok=True)
            self._instance = InstanceLock(data_dir / 'desktop.lock')
            if not self._instance.acquire():
                self._raise_startup_error('SD-START-003', RuntimeError())
            self.db = core.connect(data_dir / 'signaldesk.sqlite3')
            self.live_store = LiveStore(self.db)
        except Exception as exc:
            if getattr(exc, 'code', None) == 'SD-START-003':
                raise
            self._raise_startup_error('SD-DB-001', exc)
        self.selected = tk.StringVar()
        self.stake = tk.StringVar(value='1')
        self.payout = tk.StringVar(value='0.92')
        self.status = tk.StringVar(value='Подключите демосчёт Pocket Option или импортируйте CSV.')
        self.live_text = tk.StringVar(value='Pocket Option DEMO · отключено')
        self.chart_minutes = tk.IntVar(value=2)
        self.chart_source = tk.StringVar(value='Свечи 2 мин · исторический CSV')
        self._feed = None
        self._live_state = 'stopped'
        self._live_detail = 'Отключено'
        self._stream_ts = None
        self._stream_received = None
        self._live_count = 0
        self._catalog = {}
        self._latest_by_asset = {}
        self.market_window = None
        self._live_stopping = False
        self._closing = False
        self._poll_id = None
        self.balance_text = tk.StringVar(value='$1 000.00')
        self.wins_text = tk.StringVar(value='Победы: 0')
        self.losses_text = tk.StringVar(value='Поражения: 0')
        self.pnl_text = tk.StringVar(value='PnL: $0.00')
        self.closed_text = tk.StringVar(value='Закрыто сделок: 0')
        self.risk_text = tk.StringVar(value='Риск: —')
        self.chart_caption = tk.StringVar(value='Нет данных · свечи 2 мин')
        self.signal_asset = tk.StringVar(value='Нет данных')
        self.signal = tk.StringVar(value='Загрузите котировки для расчёта.')
        self.analysis_window = None
        self.demo_statistics_window = None
        self.operations_window = None
        self.candidate = None
        self.pred_id = None
        self._displayed_asset = None
        self._paper_balance = 1000.0
        try:
            self.build()
        except Exception as exc:
            self.db.close()
            self._raise_startup_error('SD-UI-001', exc)
        self.stake.trace_add('write', lambda *_: self._update_risk())
        self.refresh()
        self.protocol('WM_DELETE_WINDOW', self.on_close)
        self._poll_id = self.after(500, self._poll_live)

    @staticmethod
    def _raise_startup_error(code, exc):
        error = RuntimeError(record_error(code, exc))
        error.code = code
        raise error from None

    @staticmethod
    def _popup(title, message, parent):
        try:
            messagebox.showerror(title, message, parent=parent)
        except Exception:
            # Tk itself may be unavailable; startup handling can still show
            # the code in the launcher and the safe error journal.
            pass

    def _notify_error(self, code, exc, title='Ошибка'):
        message = record_error(code, exc)
        try:
            self.status.set(message)
        except Exception:
            pass
        self._popup(title, message, self)
        return message

    def report_callback_exception(self, exc_type, exc, traceback):
        self._notify_error('SD-UI-999', exc, 'Ошибка интерфейса')

    def _configure_style(self):
        style = ttk.Style(self)
        style.theme_use('clam')
        style.configure('.', font=('Segoe UI', 10), background=BG, foreground=TEXT)
        style.configure('TFrame', background=BG)
        style.configure('TLabel', background=BG, foreground=TEXT)
        style.configure('TButton', background='#34393e', foreground=TEXT, padding=(10, 8), borderwidth=0)
        style.map('TButton', background=[('active', '#454d54'), ('disabled', '#282c30')], foreground=[('disabled', '#777c82')])
        style.configure('Accent.TButton', background='#215a3c', foreground=TEXT)
        style.map('Accent.TButton', background=[('active', '#2c754e')])
        style.configure('TEntry', fieldbackground='#16191d', foreground=TEXT, insertcolor=TEXT, padding=7)
        style.configure('TCombobox', fieldbackground='#16191d', background='#34393e', foreground=TEXT, arrowcolor=TEXT, padding=6)
        style.map('TCombobox', fieldbackground=[('readonly', '#16191d')], foreground=[('readonly', TEXT)], selectbackground=[('readonly', '#16191d')], selectforeground=[('readonly', TEXT)])
        style.configure('TCheckbutton', background=BG, foreground=TEXT)
        style.map('TCheckbutton', background=[('active', BG)])
        self.option_add('*TCombobox*Listbox.background', '#16191d')
        self.option_add('*TCombobox*Listbox.foreground', TEXT)
        self.option_add('*TCombobox*Listbox.selectBackground', '#215a3c')

    def on_close(self):
        self._closing = True
        if self._poll_id is not None:
            self.after_cancel(self._poll_id)
        if self._feed is not None:
            self._feed.stop()
        if self.analysis_window is not None and self.analysis_window.winfo_exists():
            self.analysis_window.close()
        operations=self.__dict__.get('operations_window')
        if operations is not None and operations.winfo_exists():operations.close()
        self.db.close()
        if self.__dict__.get('_instance') is not None:
            self._instance.close()
        self.destroy()

    @staticmethod
    def _label(parent, text=None, variable=None, size=11, color=TEXT, bold=False, **kwargs):
        return tk.Label(
            parent, text=text, textvariable=variable, bg=CARD, fg=color,
            font=('Segoe UI', size, 'bold' if bold else 'normal'),
            anchor='w', justify='left', **kwargs,
        )

    def build(self):
        header = tk.Frame(self, bg=BG)
        header.pack(fill='x', padx=20, pady=(18, 10))
        tk.Label(header, text='SIGNAL DESK', bg=BG, fg=TEXT, font=('Segoe UI', 23, 'bold')).pack(side='left')
        tk.Label(header, text='DEMO / PAPER · исследование', bg=BG, fg=MUTED, font=('Segoe UI', 11)).pack(side='left', padx=18)
        self.analysis_button = ttk.Button(header, text='Анализ OpenAI', style='Accent.TButton', command=self.open_analysis)
        self.analysis_button.pack(side='right')
        ttk.Button(header, text='Журнал ошибок', command=self.open_error_log).pack(side='right', padx=8)
        toolbar = tk.Frame(self, bg=BG)
        toolbar.pack(fill='x', padx=20, pady=(0, 14))
        ttk.Button(toolbar, text='Импорт котировок CSV', command=self.load_csv).pack(side='left')
        ttk.Button(toolbar, text='Импорт новостей CSV', command=self.load_news).pack(side='left', padx=8)
        tk.Label(toolbar, text='Актив:', bg=BG, fg=MUTED, font=('Segoe UI', 10)).pack(side='left', padx=(10, 6))
        self.asset_box = ttk.Combobox(toolbar, textvariable=self.selected, state='readonly', width=28)
        self.asset_box.pack(side='left')
        self.asset_box.bind('<<ComboboxSelected>>', self._on_asset_selected)
        ttk.Button(toolbar, text='Обновить', command=self.refresh).pack(side='left', padx=8)

        connection = tk.Frame(self, bg=BG)
        connection.pack(fill='x', padx=20, pady=(0, 12))
        self.live_button = ttk.Button(connection, text='Подключить Pocket Option',
                                      style='Accent.TButton', command=self.toggle_live)
        self.live_button.pack(side='left')
        ttk.Button(connection, text='Все активы', command=self.open_market).pack(side='left', padx=(8, 0))
        ttk.Button(connection, text='Статистика DEMO', command=self.open_demo_statistics).pack(side='right')
        ttk.Button(connection, text='Состояние проекта', command=self.open_operations).pack(side='right',padx=8)
        self.live_label = tk.Label(connection, textvariable=self.live_text, bg=BG, fg=MUTED,
                                   font=('Segoe UI', 10), anchor='w', wraplength=660, justify='left')
        self.live_label.pack(side='left', padx=14)

        body = tk.Frame(self, bg=BG)
        body.pack(fill='both', expand=True, padx=20)
        body.rowconfigure(0, weight=1)
        body.columnconfigure(0, minsize=245)
        body.columnconfigure(1, weight=1, minsize=395)
        body.columnconfigure(2, minsize=300)
        left = tk.Frame(body, bg=CARD, padx=18, pady=16, highlightbackground=BORDER, highlightthickness=1)
        middle = tk.Frame(body, bg=CARD, padx=18, pady=16, highlightbackground=BORDER, highlightthickness=1)
        right = tk.Frame(body, bg=CARD, padx=18, pady=16, highlightbackground=BORDER, highlightthickness=1)
        left.grid(row=0, column=0, sticky='nsew', padx=(0, 10))
        middle.grid(row=0, column=1, sticky='nsew', padx=5)
        right.grid(row=0, column=2, sticky='nsew', padx=(10, 0))
        self._label(left, 'АНАЛИТИКА', size=16).pack(fill='x', pady=(0, 12))
        self._label(left, 'Баланс (демо)', color=MUTED, size=13).pack(fill='x')
        self._label(left, variable=self.balance_text, size=25, bold=True).pack(fill='x', pady=(5, 8))
        self._label(left, variable=self.wins_text, size=12).pack(fill='x', pady=2)
        self._label(left, variable=self.losses_text, size=12).pack(fill='x', pady=2)
        self._label(left, variable=self.pnl_text, size=11, color=MUTED).pack(fill='x', pady=(8, 2))
        self._label(left, variable=self.risk_text, size=11, color=ORANGE).pack(fill='x', pady=(10, 7))
        self._label(left, 'Ставка ($)', color=MUTED).pack(fill='x', pady=(2, 3))
        ttk.Entry(left, textvariable=self.stake, width=17).pack(fill='x')
        self._label(left, 'Выплата (0.92 = 92%)', color=MUTED).pack(fill='x', pady=(7, 3))
        ttk.Entry(left, textvariable=self.payout, width=17).pack(fill='x')
        self.payout_button = ttk.Button(left, text='Записать выплату', command=self.save_payout)
        self.payout_button.pack(fill='x', pady=5)
        self._label(left, variable=self.closed_text, size=9, color=MUTED, wraplength=205).pack(fill='x', side='bottom', pady=(4, 0))

        chart_head = tk.Frame(middle, bg=CARD)
        chart_head.pack(fill='x')
        self._label(chart_head, 'ГРАФИК', size=16).pack(side='left')
        for minutes in (5, 2, 1):
            tk.Radiobutton(chart_head, text=f'{minutes} мин', value=minutes,
                           variable=self.chart_minutes, command=self.draw_chart, indicatoron=False,
                           fg='white', bg='#343A43', selectcolor='#126856', activeforeground='white',
                           activebackground='#166C60', font=('Segoe UI', 10), relief='flat',
                           padx=9, pady=4, highlightthickness=0).pack(side='right', padx=2)
        self._label(middle, variable=self.chart_caption, size=10, color=MUTED, wraplength=390).pack(fill='x', pady=(12, 4))
        self.chart = tk.Canvas(middle, bg=CARD, highlightthickness=0, width=360, height=340)
        self.chart.pack(fill='both', expand=True, pady=(6, 10))
        self.chart.bind('<Configure>', lambda event: self.draw_chart())
        self._label(middle, variable=self.chart_source, size=11, color=MUTED).pack(fill='x')
        self._label(middle, 'Оранжевая линия: SMA10 закрытий свечей,\nесли доступно не менее 10 свечей.', size=9, color=MUTED).pack(fill='x', pady=(8, 0))

        self._label(right, 'СИГНАЛЫ', size=16).pack(fill='x', pady=(0, 20))
        self.signal_badge = tk.Label(right, text='NO SIGNAL', bg='#3b3e42', fg=TEXT, font=('Segoe UI', 17, 'bold'), padx=14, pady=8, anchor='w')
        self.signal_badge.pack(anchor='w')
        self._label(right, variable=self.signal_asset, size=13, wraplength=260).pack(fill='x', pady=(8, 4))
        self._label(right, variable=self.signal, size=10, color=MUTED, wraplength=255).pack(fill='x', pady=(0, 8))
        self.calculate_button = ttk.Button(right, text='Рассчитать и записать сигнал', command=self.calculate)
        self.calculate_button.pack(fill='x')
        self.paper_button = ttk.Button(right, text='Открыть PAPER-сделку', command=self.paper)
        self.paper_button.pack(fill='x', pady=5)
        self.settle_button = ttk.Button(right, text='Проверить экспирации', command=self.settle)
        self.settle_button.pack(fill='x')
        self._label(right, 'Последние прогнозы', size=11, color=MUTED).pack(fill='x', pady=(12, 4))
        self.history = tk.Text(right, width=30, height=3, state='disabled', bg=CARD, fg=MUTED, insertbackground=TEXT, relief='flat', font=('Segoe UI', 9), wrap='word', highlightthickness=0)
        self.history.pack(fill='both', expand=True)
        footer = tk.Frame(self, bg=BG)
        footer.pack(fill='x', padx=20, pady=(12, 14))
        tk.Label(footer, textvariable=self.status, bg=BG, fg=ORANGE, font=('Segoe UI', 10), anchor='w', wraplength=1200, justify='left').pack(fill='x')
        tk.Label(footer, text='Демокотировки и исследование. Баланс слева — локальная PAPER-модель. Реальные ордера не отправляются.', bg=BG, fg=MUTED, font=('Segoe UI', 9), anchor='w').pack(fill='x', pady=(5, 0))

    def toggle_live(self):
        if self._feed is not None and self._feed.is_alive():
            self._live_stopping = True
            self._live_state = 'stopped'
            self._live_detail = 'Остановка соединения'
            self._feed.stop()
            self.live_button.configure(state='disabled')
            self._update_live_display()
            return
        path = filedialog.askopenfilename(parent=self, title='HAR демосчёта Pocket Option',
                                          initialdir=str(Path.home() / 'Downloads'),
                                          filetypes=[('Запись сетевых запросов', '*.har')])
        if not path:
            return
        from .live import LiveFeed
        self._feed = LiveFeed(path)
        self._live_state = 'connecting'
        self._live_detail = 'Подключение'
        self._stream_ts = self._stream_received = None
        self._live_count = 0
        self._catalog = {}
        self._latest_by_asset = {}
        self._live_stopping = False
        self.live_button.configure(text='Отключить', state='normal')
        self.selected.set(LIVE_PREFIX + self._feed.asset)
        self._feed.start()
        self._update_live_display()
        self.refresh()

    def _live_fresh(self):
        values = self.__dict__
        symbol = self.selected.get().removeprefix(LIVE_PREFIX)
        quote = values.get('_latest_by_asset', {}).get(symbol, {})
        meta = values.get('_catalog', {}).get(symbol, {})
        return (meta.get('available', True)
                and feed_is_fresh(values.get('_live_state'), quote.get('ts'),
                                  quote.get('received_monotonic')))

    def _asset_name(self, symbol):
        return self.__dict__.get('_catalog', {}).get(symbol, {}).get('name', symbol)

    def _on_asset_selected(self, event=None):
        asset = self.selected.get()
        if live_asset(asset) and self._feed is not None and self._feed.is_alive():
            self._feed.select_asset(asset.removeprefix(LIVE_PREFIX))
        self.refresh()

    def select_live_asset(self, symbol):
        if symbol not in self._catalog:
            return
        self.selected.set(LIVE_PREFIX + symbol)
        self._on_asset_selected()
        self.lift()

    def open_market(self):
        if self.market_window is None or not self.market_window.winfo_exists():
            from .market_ui import MarketWindow
            self.market_window = MarketWindow(self, self.select_live_asset)
        self.market_window.lift()
        self.market_window.render(list(self._catalog.values()), self._latest_by_asset, self._live_state)

    def _update_live_display(self):
        if self._feed is not None and not self._feed.is_alive():
            self.live_button.configure(text='Подключить Pocket Option', state='normal')
            if self._live_state == 'stopped':
                self._live_detail = 'Получение котировок остановлено.'
        now, mono = time.time(), time.monotonic()
        available = {s for s, m in self._catalog.items() if m['available']}
        fresh_count = sum(feed_is_fresh(self._live_state, q['ts'], q['received_monotonic'],
                                       utc=now, monotonic=mono)
                          for symbol, q in self._latest_by_asset.items()
                          if symbol in available or not self._catalog)
        fresh = fresh_count > 0
        if fresh:
            text = f'ОНЛАЙН · свежие цены {fresh_count}/{len(available) or len(self._latest_by_asset)} · обновлений {self._live_count}'
        elif self._live_state == 'live':
            text = 'НЕТ СВЕЖИХ КОТИРОВОК · ожидание обновления'
        else:
            text = self._live_detail
        self.live_text.set('Pocket Option DEMO · ' + text)
        self.live_label.configure(fg=GREEN if fresh else ORANGE if self._live_state != 'stopped' else MUTED)

    def _poll_live(self):
        if self._closing:
            return
        try:
            changed = False
            if self._feed is not None:
                batches = []
                for _ in range(16):
                    try:
                        event = self._feed.events.get_nowait()
                    except queue.Empty:
                        break
                    if event['type'] == 'state':
                        if not self._live_stopping:
                            self._live_state = event['state']
                            self._live_detail = event['detail']
                    elif event['type'] == 'assets':
                        self._catalog = {a['symbol']: a for a in event['assets']}
                        changed = True
                    elif event['type'] == 'quotes':
                        batches.extend(event['quotes'])
                        stream = [q for q in event['quotes'] if q['kind'] == 'stream']
                        self._live_count += len(stream)
                        if stream:
                            for quote in stream:
                                prior = self._latest_by_asset.get(quote['asset'])
                                if prior is None or quote['ts'] > prior['ts']:
                                    self._latest_by_asset[quote['asset']] = dict(
                                        quote, received_monotonic=event['received_monotonic'])
                            newest = max(q['ts'] for q in stream)
                            if self._stream_ts is None or newest > self._stream_ts:
                                self._stream_ts = newest
                                self._stream_received = event['received_monotonic']
                if batches:
                    self.live_store.add(batches)
                    changed = True
            self._update_live_display()
            if live_asset(self.selected.get()) or changed:
                self.refresh()
            if self.market_window is not None and self.market_window.winfo_exists():
                self.market_window.render(list(self._catalog.values()), self._latest_by_asset, self._live_state)
        except Exception as exc:
            self._live_stopping = True
            if self._feed is not None:
                self._feed.stop()
            self._live_state = 'error'
            self._live_detail = record_error('SD-LIVE-001', exc)
            self.status.set(self._live_detail)
            self._update_live_display()
        finally:
            if not self._closing:
                self._poll_id = self.after(500, self._poll_live)

    def open_analysis(self):
        try:
            if live_asset(self.selected.get()):
                return
            if self.analysis_window is not None and self.analysis_window.winfo_exists():
                self.analysis_window.lift()
                return
            self.analysis_window = AnalysisWindow(self, self.db, self.selected.get)
        except Exception as exc:
            self._notify_error('SD-UI-001', exc, 'Окно анализа OpenAI')

    def open_operations(self):
        from .operations_ui import OperationsWindow
        old=self.operations_window
        if old is not None and old.winfo_exists():
            old.lift();return
        self.operations_window=OperationsWindow(self)

    def open_demo_statistics(self):
        """Display the saved server-DEMO snapshot without touching broker/data APIs."""
        try:
            old = self.__dict__.get('demo_statistics_window')
            if old is not None and old.winfo_exists():
                old.lift()
                return
            window = tk.Toplevel(self)
            self.demo_statistics_window = window
            window.title('Signal Desk — общая статистика DEMO')
            window.geometry('980x650')
            window.configure(bg=BG)
            top = tk.Frame(window, bg=BG)
            top.pack(fill='x', padx=12, pady=10)
            tk.Label(top, text='Сохранённая сводка серверных DEMO-заявок',
                     bg=BG, fg=TEXT, font=('Segoe UI', 11, 'bold')).pack(side='left')
            journal = ScrolledText(window, wrap='word', bg=CARD, fg=TEXT,
                                   insertbackground=TEXT, relief='flat',
                                   font=('Consolas', 10), padx=12, pady=12)
            journal.pack(fill='both', expand=True, padx=12, pady=(0, 12))

            def reload_report():
                report = Path(__file__).resolve().parent.parent / 'reports' / 'trades' / 'trade_statistics.md'
                if report.is_file():
                    if report.stat().st_size > 1024 * 1024:
                        raise ValueError('Statistics report is too large')
                    text = report.read_text(encoding='utf-8-sig')
                else:
                    text = 'Сводка пока не создана. Запустите UPDATE_STATISTICS.cmd в папке приложения, затем нажмите «Перечитать».'
                journal.configure(state='normal')
                journal.delete('1.0', 'end')
                journal.insert('1.0', text)
                journal.configure(state='disabled')

            ttk.Button(top, text='Перечитать', command=reload_report).pack(side='right')
            tk.Label(window, text='Обновление данных из баз: UPDATE_STATISTICS.cmd в папке приложения.',
                     bg=BG, fg=MUTED, font=('Segoe UI', 10)).pack(pady=(0, 10))
            reload_report()
        except Exception as exc:
            self._notify_error('SD-ANALYTICS-001', exc, 'Статистика DEMO')

    def open_error_log(self):
        try:
            text = read_error_log()
            window = tk.Toplevel(self)
            window.title('Signal Desk — журнал ошибок')
            window.geometry('850x480')
            window.configure(bg=BG)
            journal = ScrolledText(
                window, wrap='word', bg=CARD, fg=TEXT, insertbackground=TEXT,
                relief='flat', font=('Consolas', 10), padx=12, pady=12,
            )
            journal.pack(fill='both', expand=True, padx=12, pady=12)
            journal.insert('1.0', text or 'Записей об ошибках пока нет.')
            journal.configure(state='disabled')
        except Exception as exc:
            self._notify_error('SD-LOG-001', exc, 'Журнал ошибок')

    def load_csv(self):
        try:
            path = filedialog.askopenfilename(filetypes=[('CSV', '*.csv')])
            if not path:
                return
            count = core.import_csv(self.db, path)
            for asset in core.assets(self.db):
                core.settle(self.db, asset)
            self.status.set(f'Импортировано строк: {count}. Источник: CSV, не онлайн.')
            self.refresh()
        except Exception as exc:
            self._notify_error('SD-IMPORT-001', exc, 'Ошибка импорта котировок')

    def load_news(self):
        try:
            path = filedialog.askopenfilename(filetypes=[('CSV', '*.csv')])
            if not path:
                return
            count = core.import_news_csv(self.db, path)
            self.status.set(f'Загружено событий: {count}. Источник: CSV; проверяйте достоверность календаря.')
            self.refresh()
        except Exception as exc:
            self._notify_error('SD-NEWS-001', exc, 'Ошибка импорта новостей')

    @staticmethod
    def _money(value):
        return f'${value:,.2f}'.replace(',', ' ')

    @staticmethod
    def _utc_label(ts):
        try:
            return datetime.fromtimestamp(ts, timezone.utc).strftime('%H:%M:%S UTC')
        except (OverflowError, OSError, ValueError):
            return str(ts) + ' UTC'

    def _update_risk(self):
        try:
            stake = float(self.stake.get())
            if not math.isfinite(stake) or stake <= 0 or self._paper_balance <= 0:
                raise ValueError
            percent = stake / self._paper_balance * 100
            if not math.isfinite(percent):
                raise ValueError
            self.risk_text.set(f'Риск: {percent:.2f}% демобаланса')
        except (ValueError, ZeroDivisionError):
            self.risk_text.set('Риск: —')

    def refresh(self):
        try:
            names = core.assets(self.db)
            if self.__dict__.get('live_store') is not None:
                names += self.live_store.assets()
                names += [LIVE_PREFIX + s for s in self.__dict__.get('_catalog', {})]
                if self._feed is not None:
                    names.append(LIVE_PREFIX + self._feed.asset)
                names = sorted(set(names))
            self.asset_box['values'] = names
            if self.selected.get() not in names:
                self.selected.set(names[0] if names else '')
        except Exception as exc:
            self.status.set(record_error('SD-DB-001', exc))
        asset = self.selected.get()
        if asset != self._displayed_asset:
            self.pred_id = None
            self.candidate = None
            self._displayed_asset = asset
            if live_asset(asset) and self.analysis_window is not None and self.analysis_window.winfo_exists():
                self.analysis_window.close()
        # Each section catches its own failure. A broken statistics query must
        # not prevent drawing prices or displaying the signal section.
        self.refresh_analytics()
        self.refresh_signals(asset)
        self.draw_chart()
        for name in ('calculate_button', 'paper_button', 'settle_button', 'payout_button', 'analysis_button'):
            button = self.__dict__.get(name)
            if button is not None:
                button.configure(state='disabled' if live_asset(asset) else 'normal')
        if live_asset(asset):
            self.status.set('Pocket Option DEMO · только котировки · ' + self._live_detail)

    def refresh_analytics(self):
        try:
            stats = core.trade_stats(self.db)
            self._paper_balance = stats['balance']
            self.balance_text.set(self._money(stats['balance']))
            self.wins_text.set(f"Победы: {stats['wins']}")
            self.losses_text.set(f"Поражения: {stats['losses']}")
            self.pnl_text.set('PnL: ' + self._money(stats['pnl']))
            self.closed_text.set(f"Закрыто: {stats['closed']} · только PAPER")
            self._update_risk()
        except Exception as exc:
            message = record_error('SD-ANALYTICS-001', exc)
            self._paper_balance = 0.0
            self.balance_text.set('Ошибка')
            self.wins_text.set('SD-ANALYTICS-001')
            self.losses_text.set('')
            self.pnl_text.set('')
            self.risk_text.set('Риск: —')
            self.closed_text.set(message)
            self.status.set(message)

    def _signal_error(self, exc):
        message = record_error('SD-SIGNAL-001', exc)
        self.pred_id = None
        self.candidate = None
        self.signal_asset.set(self.selected.get() or 'Нет данных')
        self.signal_badge.configure(text='SD-SIGNAL-001', fg=RED, bg='#492628')
        self.signal.set(message)
        self.status.set(message)
        return message

    def refresh_signals(self, asset):
        try:
            if live_asset(asset):
                self.candidate = self.pred_id = None
                symbol = asset.removeprefix(LIVE_PREFIX)
                self.signal_asset.set(self._asset_name(symbol) + ' · демосчёт')
                fresh = self._live_fresh()
                self.signal_badge.configure(text='LIVE' if fresh else 'ОЖИДАНИЕ',
                                            fg=GREEN if fresh else ORANGE, bg='#183e2a' if fresh else '#3b3e42')
                closed = not self.__dict__.get('_catalog', {}).get(symbol, {}).get('available', True)
                self.signal.set('Рынок сейчас закрыт.' if closed else
                                'Поток котировок активен.' if fresh else 'Свежие котировки не поступают.')
                self.set_text(self.history, 'В этом режиме доступен просмотр котировок.\n\n'
                              'Расчёт исторических сигналов и PAPER-сделки доступны для CSV.\n\n'
                              'OHLC строится из полученных тиков; возможны пропуски во время обрывов.')
                return
            rows = self.db.execute(
                'SELECT created_ts,direction,status,outcome FROM predictions WHERE asset=? ORDER BY id DESC LIMIT 15',
                (asset,),
            ).fetchall()
            self.set_text(self.history, '\n'.join(
                f'{self._utc_label(ts)}  {direction}\n{status} {outcome or ""}'
                for ts, direction, status, outcome in rows
            ) or 'Прогнозов пока нет.')
            current = core.predict(self.db, asset) if asset else None
            # A saved entry must still match the data shown in the signal card.
            if self.candidate and (
                not current or current.get('status') != 'CANDIDATE'
                or current.get('ts') != self.candidate.get('ts')
                or current.get('direction') != self.candidate.get('direction')
                or current.get('source') != self.candidate.get('source')
            ):
                self.pred_id = None
                self.candidate = None
            self._show_signal(asset, current)
            if asset:
                last = self.db.execute('SELECT MAX(ts) FROM ticks WHERE asset=?', (asset,)).fetchone()[0]
                risk = core.news_risk(self.db, asset, last)
                if risk['blocked']:
                    self.status.set('НОВОСТНОЙ РИСК: ' + risk['reason'])
        except Exception as exc:
            self._signal_error(exc)

    def _show_signal(self, asset, candidate):
        self.signal_asset.set(asset or 'Нет данных')
        if candidate and candidate.get('status') == 'CANDIDATE':
            direction = candidate['direction']
            color, badge_bg = (GREEN, '#183e2a') if direction == 'UP' else (RED, '#492628')
            self.signal_badge.configure(text=direction, fg=color, bg=badge_bg)
            self.signal.set(
                f"На 60 сек · исторический CSV\nЦена: {candidate['price']:.6f}\n"
                f"{self._utc_label(candidate['ts'])}\nВероятность не оценена."
            )
        else:
            self.signal_badge.configure(text='NO SIGNAL', fg=TEXT, bg='#3b3e42')
            self.signal.set(candidate.get('reason', 'Нет данных') if candidate else 'Загрузите котировки для расчёта.')

    @staticmethod
    def set_text(widget, text):
        widget.configure(state='normal')
        widget.delete('1.0', 'end')
        widget.insert('end', text)
        widget.configure(state='disabled')

    def draw_chart(self):
        try:
            self._draw_chart()
        except Exception as exc:
            message = record_error('SD-CHART-001', exc)
            self.chart_caption.set('SD-CHART-001')
            self.status.set(message)
            try:
                self.chart.delete('all')
                self.chart.create_text(
                    max(self.chart.winfo_width(), 100) // 2,
                    max(self.chart.winfo_height(), 100) // 2,
                    text=message, fill=RED, font=('Segoe UI', 11),
                    width=max(self.chart.winfo_width() - 30, 70), justify='center',
                )
            except Exception:
                # If Tk's canvas itself failed, the caption and footer still
                # identify the affected section.
                pass

    def _draw_chart(self):
        canvas = self.chart
        canvas.delete('all')
        asset = self.selected.get()
        is_live = live_asset(asset)
        period = self.__dict__.get('chart_minutes')
        minutes = period.get() if period is not None else 1
        interval = minutes * 60
        if is_live:
            candles, last = self.live_store.chart(asset, interval=interval)
            rows = [last] if last else []
        else:
            rows = core.recent(self.db, asset, 600 * minutes)
            candles = aggregate_candles(rows, interval)[-45:]
        source_label = self.__dict__.get('chart_source')
        if source_label is not None:
            source_label.set((f'Свечи {minutes} мин · Pocket Option DEMO · ' +
                              ('онлайн' if self._live_fresh() else 'сохранённые котировки') +
                              '\nUTC · поправка времени источника −2 ч')
                             if is_live else f'Свечи {minutes} мин · исторический CSV')
        width, height = max(canvas.winfo_width(), 100), max(canvas.winfo_height(), 100)
        if not rows:
            self.chart_caption.set((asset or 'Нет данных') + f' · свечи {minutes} мин')
            empty_text = ('Ожидание первых котировок Pocket Option DEMO.' if is_live else
                          'Нет данных или несколько источников.\nДля графика нужен один источник.')
            canvas.create_text(width // 2, height // 2, text=empty_text, fill=MUTED, font=('Segoe UI', 11), width=max(width-30, 70), justify='center')
            return
        chart_asset = self._asset_name(asset.removeprefix(LIVE_PREFIX)) + ' · DEMO' if is_live else asset
        self.chart_caption.set(f'{chart_asset}\n{self._utc_label(rows[-1][0])} · {rows[-1][1]:.6f}')
        low, high = min(c.low for c in candles), max(c.high for c in candles)
        span = high - low or max(abs(high) * 0.001, 0.001)
        low, high = low - span * 0.12, high + span * 0.12
        left, top, right, bottom = 8, 20, max(width - 72, 35), max(height - 28, 55)
        chart_height = bottom - top

        def y(price):
            return bottom - (price - low) / (high - low) * chart_height

        for index in range(5):
            price = low + (high - low) * index / 4
            yy = y(price)
            canvas.create_line(left, yy, right, yy, fill='#373b3e')
            canvas.create_text(right + 6, yy, text=f'{price:.5f}', fill=MUTED, anchor='w', font=('Segoe UI', 8))
        # X positions use real timestamps, so absent minutes remain visible gaps.
        first = candles[0].ts
        time_span = max(candles[-1].ts - first + interval, interval)
        scale = (right - left) / time_span
        candle_width = min(max(interval * scale * 0.62, 1), 16)

        def x(ts):
            return left + (ts - first + interval / 2) * scale

        for candle in candles:
            xx = x(candle.ts)
            color = GREEN if candle.close >= candle.open else RED
            canvas.create_line(xx, y(candle.high), xx, y(candle.low), fill=color, width=2)
            body_top, body_bottom = sorted((y(candle.open), y(candle.close)))
            if body_bottom - body_top < 2:
                body_bottom = body_top + 2
            canvas.create_rectangle(xx-candle_width/2, body_top, xx+candle_width/2, body_bottom, fill=color, outline=color)
        averages = close_average(candles, 10)
        if len(averages) >= 2:
            points = [coordinate for index, price in averages for coordinate in (x(candles[index].ts), y(price))]
            canvas.create_line(*points, fill=ORANGE, width=2)
        canvas.create_text(left, height-8, text=self._utc_label(candles[0].ts)[:5], fill=MUTED, anchor='w', font=('Segoe UI', 8))
        canvas.create_text(right, height-8, text=self._utc_label(candles[-1].ts)[:5] + ' UTC', fill=MUTED, anchor='e', font=('Segoe UI', 8))

    def calculate(self):
        try:
            asset = self.selected.get()
            if live_asset(asset):
                return
            if not asset:
                return
            self.candidate = core.predict(self.db, asset)
            self.pred_id = None
            if not self.candidate:
                return
            if self.candidate['status'] == 'CANDIDATE':
                try:
                    self.pred_id = core.record_prediction(self.db, asset, self.candidate)
                except sqlite3.IntegrityError:
                    self.status.set('Прогноз для этого исторического момента уже записан.')
                    self.refresh()
                    return
                self.status.set('Исторический прогноз записан. Можно открыть PAPER-сделку.')
            else:
                self.status.set('NO SIGNAL: ' + self.candidate['reason'])
            self.refresh()
        except Exception as exc:
            message = self._signal_error(exc)
            self._popup('Ошибка сигнала', message, self)

    def save_payout(self):
        try:
            asset = self.selected.get()
            if live_asset(asset):
                return
            ts = self.db.execute('SELECT MAX(ts) FROM ticks WHERE asset=?', (asset,)).fetchone()[0]
            if ts is None:
                raise ValueError('Нет котировок')
            core.add_payout(self.db, asset, ts, float(self.payout.get()))
            self.status.set('Выплата записана вручную; значение не подтверждено платформой.')
        except Exception as exc:
            self._notify_error('SD-PAYOUT-001', exc, 'Ошибка выплаты')

    def paper(self):
        try:
            if live_asset(self.selected.get()):
                return
            if self.pred_id is None:
                raise ValueError('Сначала рассчитайте новый сигнал')
            core.open_paper(self.db, self.pred_id, float(self.stake.get()), float(self.payout.get()))
            self.pred_id = None
            self.status.set('PAPER-сделка открыта. Выплата зафиксирована на момент входа.')
            self.refresh()
        except Exception as exc:
            self._notify_error('SD-PAPER-001', exc, 'Ошибка PAPER-сделки')

    def settle(self):
        try:
            if live_asset(self.selected.get()):
                return
            count = core.settle(self.db, self.selected.get())
            self.status.set(f'Закрыто прогнозов: {count}. Нужна котировка в первые 15 секунд после экспирации.')
            self.refresh()
        except Exception as exc:
            self._notify_error('SD-SETTLE-001', exc, 'Ошибка экспирации')


if __name__ == '__main__':
    App().mainloop()
