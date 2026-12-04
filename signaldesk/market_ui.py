"""Read-only market catalog. Called exclusively from Tk's main thread."""
import math
import time
import tkinter as tk
from tkinter import ttk

from .live_store import feed_is_fresh

BG = '#0b0d10'
CARD = '#222426'
TEXT = '#f5f5f7'
MUTED = '#a6a8ad'
GREEN = '#30c76f'
ORANGE = '#edb353'


def market_rows(catalog, latest, state, query='', *, utc=None, monotonic=None):
    """Prepare rows and whole-catalog counts without touching Tk or storage."""
    utc = time.time() if utc is None else utc
    monotonic = time.monotonic() if monotonic is None else monotonic
    query = query.strip().casefold()
    rows = []
    counts = {'total': len(catalog), 'available': 0, 'fresh': 0}
    for asset in catalog:
        symbol = asset['symbol']
        name = asset.get('name') or symbol
        available = asset.get('available') is True
        quote = latest.get(symbol) or {}
        ts = quote.get('ts')
        received = quote.get('received_monotonic')
        valid_ts = type(ts) in (int, float) and math.isfinite(ts)
        valid_received = type(received) in (int, float) and math.isfinite(received)
        fresh = (available and valid_ts and valid_received
                 and feed_is_fresh(state, ts, received, utc=utc, monotonic=monotonic))
        counts['available'] += available
        counts['fresh'] += fresh
        if query and query not in symbol.casefold() and query not in name.casefold():
            continue
        price = quote.get('price')
        price_text = format(price, '.10g') if type(price) in (int, float) and math.isfinite(price) else '—'
        age = f'{max(0, utc-ts):.0f} с' if valid_ts else '—'
        if not available:
            status, tag = 'Закрыт', 'closed'
        elif fresh:
            status, tag = 'Онлайн', 'live'
        elif valid_ts:
            status, tag = 'Нет свежих', 'stale'
        else:
            status, tag = 'Ожидание', 'waiting'
        rows.append({'symbol': symbol, 'name': name, 'price': price_text,
                     'age': age, 'status': status, 'tag': tag, 'fresh': fresh})
    rows.sort(key=lambda row: row['symbol'].casefold())
    return rows, counts


class MarketWindow(tk.Toplevel):
    """A reusable catalog view; render() does not schedule polling or use the network."""
    def __init__(self, parent, on_select):
        super().__init__(parent)
        self.title('Pocket Option DEMO — все активы')
        self.geometry('1000x660')
        self.minsize(720, 420)
        self.configure(bg=BG)
        self._on_select = on_select
        self._snapshot = ([], {}, 'stopped')
        self._items = set()
        self._values = {}
        self._visible = ()
        self.query = tk.StringVar()
        self.count_text = tk.StringVar(value='Ожидание каталога активов…')
        self.selected_text = tk.StringVar(value='Выберите актив для просмотра графика.')
        style = ttk.Style(self)
        style.configure('Market.Treeview', background=CARD, fieldbackground=CARD,
                        foreground=TEXT, rowheight=29, borderwidth=0, font=('Segoe UI', 10))
        style.configure('Market.Treeview.Heading', background='#34393e', foreground=TEXT,
                        font=('Segoe UI', 10, 'bold'), padding=7)
        style.map('Market.Treeview', background=[('selected', '#215a3c')],
                  foreground=[('selected', TEXT)])
        header = tk.Frame(self, bg=BG)
        header.pack(fill='x', padx=18, pady=(16, 10))
        tk.Label(header, text='Все активы', bg=BG, fg=TEXT,
                 font=('Segoe UI', 18, 'bold')).pack(side='left')
        tk.Label(header, text='Pocket Option · демосчёт', bg=BG, fg=MUTED,
                 font=('Segoe UI', 10)).pack(side='left', padx=18)
        filters = tk.Frame(self, bg=BG)
        filters.pack(fill='x', padx=18, pady=(0, 10))
        tk.Label(filters, text='Поиск:', bg=BG, fg=MUTED,
                 font=('Segoe UI', 10)).pack(side='left', padx=(0, 8))
        search = ttk.Entry(filters, textvariable=self.query, width=35)
        search.pack(side='left')
        tk.Label(filters, textvariable=self.count_text, bg=BG, fg=MUTED,
                 font=('Segoe UI', 10), anchor='w').pack(side='left', padx=16)
        table = tk.Frame(self, bg=BG)
        table.pack(fill='both', expand=True, padx=18)
        self.tree = ttk.Treeview(table, columns=('symbol', 'name', 'price', 'age', 'status'),
                                 show='headings', style='Market.Treeview', selectmode='browse')
        for column, label, width, anchor in (
            ('symbol', 'Актив', 150, 'w'), ('name', 'Название', 280, 'w'),
            ('price', 'Цена', 140, 'e'), ('age', 'Возраст', 85, 'e'),
            ('status', 'Состояние', 125, 'w'),
        ):
            self.tree.heading(column, text=label)
            self.tree.column(column, width=width, minwidth=65, anchor=anchor,
                             stretch=column in ('symbol', 'name'))
        scroll = ttk.Scrollbar(table, orient='vertical', command=self.tree.yview)
        self.tree.configure(yscrollcommand=scroll.set)
        self.tree.pack(side='left', fill='both', expand=True)
        scroll.pack(side='right', fill='y')
        self.tree.tag_configure('live', foreground=GREEN)
        self.tree.tag_configure('stale', foreground=ORANGE)
        self.tree.tag_configure('closed', foreground='#777c82')
        self.tree.tag_configure('waiting', foreground=MUTED)
        footer = tk.Frame(self, bg=BG)
        footer.pack(fill='x', padx=18, pady=(12, 16))
        self.open_button = ttk.Button(footer, text='Открыть график', command=self._open_selected,
                                      state='disabled')
        self.open_button.pack(side='right')
        tk.Label(footer, textvariable=self.selected_text, bg=BG, fg=MUTED,
                 font=('Segoe UI', 10), anchor='w', wraplength=620,
                 justify='left').pack(side='left', fill='x', expand=True)
        self.query.trace_add('write', lambda *_: self.render(*self._snapshot))
        self.tree.bind('<<TreeviewSelect>>', self._selection_changed)
        self.tree.bind('<Double-1>', self._double_click)
        self.tree.bind('<Return>', lambda _: self._open_selected())

    def render(self, catalog, latest, state):
        self._snapshot = (catalog, latest, state)
        rows, counts = market_rows(catalog, latest, state, self.query.get())
        self.count_text.set(f"Всего {counts['total']} · доступны {counts['available']} · онлайн {counts['fresh']}")
        all_ids = {'asset:' + item['symbol'] for item in catalog}
        for iid in self._items - all_ids:
            self.tree.delete(iid)
            self._values.pop(iid, None)
        self._items.intersection_update(all_ids)
        visible = tuple('asset:' + row['symbol'] for row in rows)
        visible_set = set(visible)
        for iid in set(self._visible) - visible_set:
            if iid in self._items:
                self.tree.detach(iid)
        for row in rows:
            iid = 'asset:' + row['symbol']
            values = (row['symbol'], row['name'], row['price'], row['age'], row['status'])
            update = (values, row['tag'])
            if iid not in self._items:
                self.tree.insert('', 'end', iid=iid, values=values, tags=(row['tag'],))
                self._items.add(iid)
            elif self._values.get(iid) != update:
                self.tree.item(iid, values=values, tags=(row['tag'],))
            self._values[iid] = update
        if visible != self._visible:
            for index, iid in enumerate(visible):
                self.tree.move(iid, '', index)
            self._visible = visible
        self._selection_changed()

    def _selection_changed(self, _event=None):
        selection = self.tree.selection()
        selected = selection[0] if selection and selection[0] in self._visible else None
        self.open_button.configure(state='normal' if selected else 'disabled')
        if selected:
            values = self.tree.item(selected, 'values')
            self.selected_text.set(f'{values[1]} · {values[4]}. Двойной щелчок открывает график.')
        else:
            self.selected_text.set('Выберите актив для просмотра графика. Серые строки — закрытые инструменты.')

    def _double_click(self, event):
        iid = self.tree.identify_row(event.y)
        if iid in self._visible:
            self.tree.selection_set(iid)
            self._open_selected()

    def _open_selected(self):
        selection = self.tree.selection()
        if selection and selection[0] in self._visible:
            symbol = selection[0].removeprefix('asset:')
            self._on_select(symbol)

