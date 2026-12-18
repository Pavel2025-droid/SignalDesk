"""Bounded overnight research and explicitly authorized Pocket Option DEMO trials.

No desktop automation. Demo stakes are either explicitly fixed or follow the
persisted 1-3-9-27 progression (or a saved legacy profile), with a 60-second expiration, after the server
has positively identified a demo balance. Secrets stay
in memory; unknown order outcomes are never retried.
"""
from __future__ import annotations
import argparse
import ctypes
import hashlib
import json
import math
import os
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
import sys
import time
from collections import deque
from datetime import datetime, timedelta, timezone

import websocket
from . import live
from .clock_health import ClockMonitor
from .atomic_status import atomic_json
from .instance import InstanceLock
from .staking import ProgressionPlan, PROGRESSION_STAKES, LEGACY_PROGRESSION_STAKES

MOSCOW = timezone(timedelta(hours=3))
POOL = ('EURUSD_otc', 'GBPUSD_otc', 'USDJPY_otc', 'EURUSD', 'GBPUSD', 'USDJPY')
DEMO_STAKES = (1, 10, 20)
COLLECTOR_KEEPALIVE_SECONDS = 20


class FrameIdleError(live.TransportError):
    """No Socket.IO frame arrived within the connection watchdog window."""


class QuoteIdleError(live.TransportError):
    """The connection stayed alive without fresh market quotes."""


class SocketEofError(live.TransportError):
    """The transport returned an empty frame / end of stream."""


SCHEMA = '''
CREATE TABLE IF NOT EXISTS quotes(asset TEXT,ts REAL,price REAL,kind TEXT,received REAL,raw_ts REAL,
 PRIMARY KEY(asset,ts));
CREATE TABLE IF NOT EXISTS bars(asset TEXT,minute INTEGER,o REAL,h REAL,l REAL,c REAL,
 first_ts REAL,last_ts REAL,n INTEGER,PRIMARY KEY(asset,minute));
CREATE TABLE IF NOT EXISTS predictions(id INTEGER PRIMARY KEY,asset TEXT,model TEXT,created REAL,
 due REAL,entry_ts REAL,entry REAL,direction TEXT,status TEXT DEFAULT 'PENDING',exit REAL,
 outcome TEXT, UNIQUE(asset,model,created));
CREATE TABLE IF NOT EXISTS demo_orders(request_id INTEGER PRIMARY KEY,asset TEXT,direction TEXT,
 amount REAL,created REAL,horizon INTEGER,status TEXT,broker_id TEXT,entry REAL,exit REAL,
 profit REAL,closed REAL,payout REAL,reason TEXT);
CREATE TABLE IF NOT EXISTS events(ts REAL,code TEXT);
CREATE TABLE IF NOT EXISTS market_assets(asset TEXT PRIMARY KEY,payout REAL,available INTEGER,
 time60 INTEGER,updated REAL,connection_epoch REAL);
CREATE TABLE IF NOT EXISTS asset_payout_events(asset TEXT,ts REAL,payout REAL,available INTEGER,
 time60 INTEGER);
CREATE INDEX IF NOT EXISTS prediction_due ON predictions(status,due);
CREATE INDEX IF NOT EXISTS asset_payout_event_time ON asset_payout_events(asset,ts);
'''


class Decoder:
    """Socket.IO decoder for named price, demo-balance and order events only."""
    ALLOWED = {'successauth', 'updateAssets', 'updateHistoryNewFast', 'updateStream',
               'successupdateBalance', 'updateOpenedDeals', 'updateClosedDeals',
               'successopenOrder', 'failopenOrder', 'successcloseOrder', 'errorauth', 'failauth'}

    def __init__(self):
        self.pending = None

    def feed(self, data):
        if not isinstance(data, (bytes, str)) or len(data) > live.MAX_FRAME:
            raise live.ProtocolError()
        if isinstance(data, bytes):
            event, self.pending = self.pending, None
            if event is None:
                raise live.ProtocolError()
            return [(event, json.loads(data))] if event in self.ALLOWED else []
        if data in ('2', '3'):
            return []
        match = re.fullmatch(r'(42|451-)(\d*)(\[.*\])', data, re.S)
        if not match:
            return []
        packet = json.loads(match[3])
        if not isinstance(packet, list) or not packet or not isinstance(packet[0], str):
            raise live.ProtocolError()
        name = packet[0]
        payload = packet[1] if len(packet) > 1 else None
        if match[1] == '451-':
            if self.pending is not None or payload != {'_placeholder': True, 'num': 0}:
                raise live.ProtocolError()
            self.pending = name
            return []
        return [(name, payload)] if name in self.ALLOWED else []


class Research:
    def __init__(self, folder):
        self.folder = Path(folder)
        self.folder.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.folder / 'analysis.sqlite3', timeout=10)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=NORMAL')
        self.db.executescript(SCHEMA)
        # Additive ledger migration: legacy rows retain NULL provenance.
        columns = {row[1] for row in self.db.execute('PRAGMA table_info(predictions)')}
        if 'model_version' not in columns:
            self.db.execute('ALTER TABLE predictions ADD COLUMN model_version TEXT')
        if 'runtime_run_id' not in columns:
            self.db.execute('ALTER TABLE predictions ADD COLUMN runtime_run_id TEXT')
        columns = {row[1] for row in self.db.execute('PRAGMA table_info(demo_orders)')}
        for name, kind in dict(prediction_id='INTEGER',delivery_batch='TEXT',message_id='INTEGER',
                signal_created='REAL',sent_at='REAL',intent_at='REAL',ack_at='REAL',entry_delay='REAL',
                source_kind='TEXT',decision_json='TEXT',rule_version='TEXT',order_sent_at='REAL',
                forecast_due='REAL',expected_order_due='REAL',expiry_offset_seconds='REAL',broker_due='REAL',
                runtime_run_id='TEXT').items():
            if name not in columns:
                self.db.execute('ALTER TABLE demo_orders ADD COLUMN '+name+' '+kind)
        self.db.executescript('''CREATE UNIQUE INDEX IF NOT EXISTS demo_order_prediction_once
            ON demo_orders(prediction_id) WHERE prediction_id IS NOT NULL;
            CREATE TABLE IF NOT EXISTS execution_checks(id INTEGER PRIMARY KEY,ts REAL,
                prediction_id INTEGER,asset TEXT,outcome TEXT,reason_codes TEXT,decision_json TEXT,source_key TEXT);''')
        self.db.commit()
        self.model_version = None
        self.runtime_run_id = None
        self.total_quotes = 0
        last_created = self.db.execute('SELECT MAX(created) FROM predictions').fetchone()[0]
        self.last_signal_minute = int(last_created // 60) if last_created is not None else None

    def event(self, code):
        # Only local, fixed event codes. Never exception text or network bodies.
        self.db.execute('INSERT INTO events VALUES (?,?)', (time.time(), code))
        self.db.commit()

    def replace_market_assets(self, catalog, observed, connection_epoch):
        """Commit one sanitized catalogue and every change for read-only consumers.

        Repeated catalogues refresh the observation time without inventing payout
        changes. The append-only history retains a dip even if it recovers before
        a consumer next reads the current snapshot.
        """
        current = {asset: (info['payout'], int(info['available']), int(info['time60']))
                   for asset, info in catalog.items()}
        with self.db:
            previous = {row[0]: row[1:] for row in self.db.execute(
                'SELECT asset,payout,available,time60 FROM market_assets')}
            self.db.execute('DELETE FROM market_assets')
            self.db.executemany('INSERT INTO market_assets VALUES (?,?,?,?,?,?)',
                [(asset, *values, observed, connection_epoch) for asset, values in current.items()])
            changes = [(asset, observed, *values) for asset, values in current.items()
                       if previous.get(asset) != values]
            for asset in previous.keys() - current.keys():
                unavailable = (previous[asset][0], 0, 0)
                if previous[asset] != unavailable:
                    changes.append((asset, observed, *unavailable))
            self.db.executemany('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)', changes)

    def invalidate_market_assets(self):
        # A disconnected catalogue must never look fresh during a reconnect.
        # Do not record a fabricated broker observation or refresh its timestamp.
        with self.db:
            self.db.execute('DELETE FROM market_assets')

    def add(self, quotes, received):
        inserted = 0
        promoted_minutes = set()
        with self.db:
            for q in quotes:
                cursor = self.db.execute('INSERT OR IGNORE INTO quotes VALUES (?,?,?,?,?,?)',
                    (q['asset'], q['ts'], q['price'], q['kind'], received, q['raw_ts']))
                if not cursor.rowcount:
                    # A replayed history point is not evidence that the same
                    # point was seen live. Promote only on the first actual
                    # stream receipt, retaining its causal receipt timestamp.
                    if q['kind'] == 'stream':
                        promoted = self.db.execute('''UPDATE quotes SET price=?,kind='stream',received=?,raw_ts=?
                            WHERE asset=? AND ts=? AND kind='history' ''',
                            (q['price'], received, q['raw_ts'], q['asset'], q['ts'])).rowcount
                        if promoted:
                            promoted_minutes.add((q['asset'], int(q['ts'] // 60) * 60))
                    continue
                inserted += 1
                minute = int(q['ts'] // 60) * 60
                self.db.execute('''INSERT INTO bars VALUES (?,?,?,?,?,?,?,?,1)
                    ON CONFLICT(asset,minute) DO UPDATE SET
                    o=CASE WHEN excluded.first_ts<bars.first_ts THEN excluded.o ELSE bars.o END,
                    h=MAX(bars.h,excluded.h),l=MIN(bars.l,excluded.l),
                    c=CASE WHEN excluded.last_ts>bars.last_ts THEN excluded.c ELSE bars.c END,
                    first_ts=MIN(bars.first_ts,excluded.first_ts),last_ts=MAX(bars.last_ts,excluded.last_ts),
                    n=bars.n+1''', (q['asset'], minute, q['price'], q['price'], q['price'],
                                    q['price'], q['ts'], q['ts']))
            # A promoted price may remove a historical extreme, not merely
            # add a new high/low. Rebuild only affected bins from unique rows.
            for asset, minute in promoted_minutes:
                rows = self.db.execute('''SELECT ts,price FROM quotes WHERE asset=? AND ts>=? AND ts<?
                    ORDER BY ts''', (asset, minute, minute + 60)).fetchall()
                prices = [row[1] for row in rows]
                self.db.execute('''INSERT OR REPLACE INTO bars VALUES (?,?,?,?,?,?,?,?,?)''',
                    (asset, minute, prices[0], max(prices), min(prices), prices[-1],
                     rows[0][0], rows[-1][0], len(rows)))
        # A failed transaction must not inflate the run's committed quote count.
        self.total_quotes += inserted

    def signal(self, asset, now):
        current_minute = int(now // 60) * 60
        rows = self.db.execute('SELECT minute,c FROM bars WHERE asset=? AND minute<? ORDER BY minute DESC LIMIT 10',
                               (asset, current_minute)).fetchall()
        if (len(rows) != 10 or rows[0][0] != current_minute - 60
                or any(rows[i][0] - rows[i+1][0] != 60 for i in range(9))):
            return None
        closes = [r[1] for r in rows]
        short, long = sum(closes[:3])/3, sum(closes)/10
        if abs(short-long) / long < 0.000001:
            return None
        return {'direction': 'call' if short > long else 'put',
                'sma3': short, 'sma10': long, 'last_closed_minute': rows[0][0]}

    def predict(self, latest, now):
        minute = int(now // 60)
        if minute == self.last_signal_minute:
            return
        self.last_signal_minute = minute
        forecasts=[]
        with self.db:
            for asset, quote in latest.items():
                if not 0 <= now - quote['ts'] <= 5:
                    continue
                signal = self.signal(asset, now)
                if signal:
                    cursor=self.db.execute('''INSERT OR IGNORE INTO predictions
                        (asset,model,created,due,entry_ts,entry,direction,model_version,runtime_run_id) VALUES (?,?,?,?,?,?,?,?,?)''',
                        (asset,'sma3_10_frozen',now,now+60,quote['ts'],quote['price'],signal['direction'],self.model_version,self.runtime_run_id))
                    if cursor.rowcount:
                        forecasts.append(dict(id=cursor.lastrowid,asset=asset,created=now,due=now+60,
                            entry_ts=quote['ts'],entry=quote['price'],direction=signal['direction']))
        if (forecasts and self.model_version is not None
                and (self.folder/'learning/learning.sqlite3').is_file()
                and (self.folder/'shadow/config.json').is_file()):
            try:
                from .shadow_live import enqueue_capture
                enqueue_capture(self.folder,forecasts,now)
            except Exception:
                # Optional paper telemetry must never roll back a forecast,
                # interrupt quotes, submit an order or bypass a trading guard.
                pass

    def evaluate(self, now):
        if type(now) not in (int,float) or not math.isfinite(now) or now<0:
            raise ValueError('A finite nonnegative settlement time is required')
        with self.db:
            for pid, asset, due, entry, direction in self.db.execute(
                    "SELECT id,asset,due,entry,direction FROM predictions WHERE status='PENDING' AND due<=?",(now,)).fetchall():
                # Freeze the first finite stream point, then assess whether it
                # was actually available. Filtering receipt time before LIMIT
                # could skip an unknown first point and cherry-pick a later one.
                row = self.db.execute('''SELECT ts,price,received FROM quotes WHERE asset=? AND kind='stream'
                    AND ts>=? AND ts<=? AND typeof(ts) IN ('real','integer')
                    AND typeof(price) IN ('real','integer') AND typeof(received) IN ('real','integer')
                    AND ABS(ts)<=1.7976931348623157e308 AND ABS(price)<=1.7976931348623157e308
                    AND ABS(received)<=1.7976931348623157e308 AND price>0 ORDER BY ts LIMIT 1''',
                    (asset,due,due+5)).fetchone()
                if row and row[0]<=row[2]<=min(now,due+5):
                    delta = row[1] - entry
                    outcome = 'TIE' if delta == 0 else 'WIN' if (delta > 0) == (direction == 'call') else 'LOSS'
                    self.db.execute("UPDATE predictions SET status='CLOSED',exit=?,outcome=? WHERE id=?",(row[1],outcome,pid))
                elif now > due+15:
                    self.db.execute("UPDATE predictions SET status='VOID',outcome='MISSING_QUOTE' WHERE id=?",(pid,))


def order_payload(asset, direction, request_id, *, demo_verified, amount=1, horizon=60,
                  progressive=False, progression_stakes=PROGRESSION_STAKES):
    from .signal_selection import is_currency_pair
    if not demo_verified or not is_currency_pair(asset) or direction not in ('call','put'):
        raise ValueError('Demo guard rejected')
    if type(progressive) is not bool:
        raise ValueError('Explicit demo staking mode required')
    if (type(progression_stakes) not in (tuple,list)
            or any(type(value) is not int for value in progression_stakes)
            or tuple(progression_stakes) not in (PROGRESSION_STAKES,LEGACY_PROGRESSION_STAKES)):
        raise ValueError('Unknown demo progression profile')
    allowed = tuple(progression_stakes) if progressive else DEMO_STAKES
    if type(amount) is not int or amount not in allowed or type(horizon) is not int or horizon != 60:
        raise ValueError('Authorized demo limits only')
    if type(request_id) is not int or not 1 <= request_id < 2**31:
        raise ValueError('Invalid request id')
    return {'asset':asset,'amount':amount,'action':direction,'isDemo':1,
            'requestId':request_id,'optionType':100,'time':60}


class NightSession:
    def __init__(self, har, folder, deadline, allow_demo_orders=False, max_trades=100,
                 stop_after_first_close=False, stake=1, progressive=False,
                 restart_progression=False, base_stake=None, min_payout=70,
                 receipt_path=None,risk_limits=None,require_receipts=False,reset_risk=False,
                 execution_source=None,defer_final_report=False):
        if type(require_receipts) is not bool or type(reset_risk) is not bool:
            raise ValueError('Execution mode flags must be explicit booleans')
        if execution_source is not None and (not allow_demo_orders or not require_receipts):
            raise ValueError('External execution source requires explicit DEMO and confirmed receipts')
        if type(defer_final_report) is not bool or (defer_final_report and
                (allow_demo_orders or max_trades!=0 or execution_source is not None)):
            raise ValueError('Deferred reporting requires quote-only mode with zero orders')
        self.defer_final_report=defer_final_report
        self.max_entry_delay = 3.0
        if type(stake) is not int or stake not in DEMO_STAKES:
            raise ValueError('Explicit fixed demo stake of 1, 10 or 20 required')
        if type(min_payout) not in (int,float) or not math.isfinite(min_payout) or not 0<=min_payout<=100:
            raise ValueError('Minimum payout must be a finite percentage from 0 to 100')
        self.min_payout = float(min_payout)
        self.har = Path(har)
        self.research = Research(folder)
        self.execution_source = None
        self.signal_source_path = (self.research.folder/'analysis.sqlite3').resolve()
        self.signal_source_db = self.research.db
        self.quotes_enabled = execution_source is None
        try:
            if execution_source is not None:
                source=Path(execution_source).expanduser().resolve()
                if source.is_dir() or source.name!='analysis.sqlite3':
                    source/= 'analysis.sqlite3'
                if source==self.signal_source_path:
                    raise ValueError('Execution ledger must be separate from its read-only analysis source')
                self.signal_source_db=sqlite3.connect(source.as_uri()+'?mode=ro',uri=True,timeout=1)
                self.signal_source_db.execute('PRAGMA query_only=ON')
                required={'predictions':{'id','asset','model','model_version','created','due','entry_ts','direction'},
                          'quotes':{'asset','ts','received','price','kind'},
                          'market_assets':{'asset','payout','available','time60','updated','connection_epoch'}}
                for table,columns in required.items():
                    actual={row[1] for row in self.signal_source_db.execute('PRAGMA table_info('+table+')')}
                    if not columns<=actual:
                        raise ValueError('External analysis source schema is incomplete')
                self.execution_source=source
                self.signal_source_path=source
            self.plan = ProgressionPlan(self.research.db, enabled=progressive,
                                        restart=restart_progression,base_stake=base_stake)
            self.require_receipts = bool(require_receipts)
            self.receipt_path = Path(receipt_path) if receipt_path is not None else None
            self.receipts = None
            self.execution_guard = None
            if self.require_receipts and self.quotes_enabled:
                from .model_validation import register_protocol,MODEL_VERSION
                register_protocol(self.research.db,time.time())
                self.research.model_version = MODEL_VERSION
            if self.require_receipts or risk_limits is not None:
                from .execution_guard import ExecutionGuard
                self.execution_guard = ExecutionGuard(self.research.db,risk_limits)
                if reset_risk:
                    self.execution_guard.reset(time.time())
        except Exception:
            if self.signal_source_db is not self.research.db:
                self.signal_source_db.close()
            self.research.db.close()
            raise
        self.deadline = deadline
        self.allow_demo_orders = allow_demo_orders
        self.max_trades = max_trades
        self.stop_after_first_close = stop_after_first_close
        self.fixed_stake = stake
        self.latest = {}
        self.catalog = {}
        self.account_catalog = {}
        self.connection_epoch = None
        self.balance = None
        self.demo_verified = False
        self.opened = None
        self.last_order = self.research.db.execute(
            'SELECT COALESCE(MAX(created),0) FROM demo_orders').fetchone()[0]
        self.trading_halted = False
        self.socket = None
        self.state = 'starting'
        from .execution_status import current_process_created_at
        self.process_started_at = current_process_created_at()
        self.collector_link = dict(connections=0,keepalives_sent=0,last_peer_close=None,
                                   last_disconnect_seconds=None,engine_pings=0)
        self._link_start = None
        self.schema = {}
        self._last_checkpoint = 0
        self.clock_monitor = ClockMonitor()
        self.execution_counts = {}
        self._last_execution_check = {}
        self.last_risk = None
        try:
            from .runtime_provenance import capture_runtime
            from .model_validation import replay_predictions,REPLAY_RULE_VERSION,MODEL_VERSION,PARAMETERS_HASH
            from .decision_quality import assess_market
            runtime=capture_runtime(self.research.folder,dict(Research_signal=Research.signal,
                Research_predict=Research.predict,Research_evaluate=Research.evaluate,
                NightSession_maybe_trade=NightSession.maybe_trade,replay_predictions=replay_predictions,
                assess_market=assess_market),context=dict(model_version=MODEL_VERSION,
                    parameters_hash=PARAMETERS_HASH,replay_rule_version=REPLAY_RULE_VERSION,
                    external_source=str(self.execution_source) if self.execution_source else None))
            self.runtime_id=runtime['runtime_id']
            self.research.runtime_run_id=self.runtime_id
            self.replay_rule_version=REPLAY_RULE_VERSION
        except Exception:
            if self.signal_source_db is not self.research.db:self.signal_source_db.close()
            self.research.db.close()
            raise

    @property
    def stake(self):
        return self.plan.next_stake(self.fixed_stake)

    def pending(self):
        return self.research.db.execute("SELECT request_id,asset,created,status,broker_id FROM demo_orders "
            "WHERE status IN ('INTENT','OPEN','UNKNOWN') ORDER BY created LIMIT 1").fetchone()

    def safe_shape(self, event, payload):
        if event not in self.schema:
            self.schema[event] = ({str(k):type(v).__name__ for k,v in payload.items()}
                                  if isinstance(payload,dict) else {'type':type(payload).__name__})
            atomic_json(self.research.folder/'event_schema.json', self.schema)

    def handle_deal(self, deal, closed=False):
        if not isinstance(deal,dict):
            return
        if 'isDemo' in deal and deal['isDemo'] != 1:
            self.trading_halted=True
            self.research.event('NON_DEMO_ACK_REJECTED')
            return
        db = self.research.db
        rid = deal.get('requestId')
        broker_id = str(deal.get('id',''))
        select='SELECT request_id,asset,amount,status,broker_id FROM demo_orders WHERE '
        by_request=db.execute(select+'request_id=?',(rid,)).fetchone() if rid is not None else None
        by_broker=db.execute(select+'broker_id=?',(broker_id,)).fetchone() if broker_id else None
        row=by_request or by_broker
        if not row:
            return
        if ((rid is not None and (type(rid) is not int or rid!=row[0]))
                or (by_request and by_broker and by_request[0]!=by_broker[0])
                or (row[4] and broker_id and row[4]!=broker_id)):
            self.trading_halted=True
            self.research.event('DEMO_ACK_ID_MISMATCH')
            return
        if row[3]=='CLOSED':
            return  # Delayed snapshots/acks must not reopen a confirmed outcome.
        amount = deal.get('amount',row[2])
        if (deal.get('asset',row[1]) != row[1] or type(amount) not in (int,float)
                or not math.isfinite(amount) or amount != row[2]):
            self.trading_halted=True
            self.research.event('DEMO_ACK_MISMATCH')
            return
        if closed:
            profit = deal.get('profit')
            if type(profit) not in (int,float) or not math.isfinite(profit):
                self.research.event('CLOSE_WITHOUT_PROFIT')
                return
            close_price = deal.get('closePrice',deal.get('price'))
            if type(close_price) not in (int,float): close_price = None
            with db:
                db.execute("UPDATE demo_orders SET status='CLOSED',profit=?,exit=?,closed=? WHERE request_id=?",
                           (float(profit),close_price,time.time(),row[0]))
                self.plan.settle_order(row[0],profit)
            if self.opened is not None:
                self.opened.pop(broker_id,None)
        else:
            price = deal.get('openPrice')
            if type(price) not in (int,float): price = None
            payout=deal.get('percentProfit')
            if type(payout) not in (int,float) or not 0<=payout<=100:payout=None
            db.execute("UPDATE demo_orders SET status='OPEN',broker_id=?,entry=?,payout=COALESCE(?,payout) WHERE request_id=?",
                       (broker_id or None,price,payout,row[0]))
            acknowledged = time.time()
            db.execute('''UPDATE demo_orders SET ack_at=COALESCE(ack_at,?),
                entry_delay=COALESCE(entry_delay,?-signal_created) WHERE request_id=?''',
                (acknowledged,acknowledged,row[0]))
            if 'closeTime' in deal:
                expiry=deal['closeTime']
                attempted=db.execute('SELECT order_sent_at FROM demo_orders WHERE request_id=?',(row[0],)).fetchone()[0]
                if (type(expiry) in (int,float) and math.isfinite(expiry) and attempted is not None
                        and attempted<=expiry<=attempted+300):
                    db.execute('UPDATE demo_orders SET broker_due=COALESCE(broker_due,?) WHERE request_id=?',
                               (float(expiry),row[0]))
                else:
                    self.research.event('BROKER_EXPIRY_UNVERIFIED')
        db.commit()

    def handle(self, event, payload, now):
        self.safe_shape(event,payload)
        if event == 'successupdateBalance' and isinstance(payload,dict):
            if type(payload.get('isDemo')) is not int or payload['isDemo'] != 1:
                self.demo_verified=False
                self.trading_halted=True
                self.research.event('NON_DEMO_BALANCE_REJECTED')
                return
            balance = payload.get('balance')
            if type(balance) in (int,float) and math.isfinite(balance) and balance >= 0:
                self.demo_verified=True; self.balance=float(balance)
        elif event == 'updateAssets' and isinstance(payload,list):
            public = live.assets_from_event(payload)
            for item,row in zip(public,payload):
                item['payout'] = row[5] if type(row[5]) in (int,float) and 0 <= row[5] <= 100 else None
                item['time60'] = any(isinstance(t,dict) and t.get('time')==60 for t in row[15]) if len(row)>15 and isinstance(row[15],list) else False
            catalog = {a['symbol']:a for a in public}
            epoch = self.connection_epoch if self.connection_epoch is not None else now
            self.research.replace_market_assets(catalog, now, epoch)
            self.catalog = catalog
            self.account_catalog = {asset:dict(info) for asset,info in catalog.items()}
        elif event == 'updateOpenedDeals' and isinstance(payload,list):
            self.opened = {str(d['id']):d for d in payload if isinstance(d,dict) and 'id'in d}
            for d in payload:self.handle_deal(d)
        elif event == 'updateClosedDeals' and isinstance(payload,list):
            for d in payload:self.handle_deal(d,True)
        elif event == 'successopenOrder' and isinstance(payload,dict):
            self.handle_deal(payload)
            if self.opened is not None and 'id'in payload:
                saved=self.research.db.execute('SELECT status FROM demo_orders WHERE broker_id=?',
                                               (str(payload['id']),)).fetchone()
                if saved is None or saved[0]!='CLOSED':
                    self.opened[str(payload['id'])]=payload
        elif event == 'successcloseOrder' and isinstance(payload,dict):
            for deal in payload.get('deals',[]):
                self.handle_deal(deal,True)
                if self.opened is not None:self.opened.pop(str(deal.get('id','')),None)
        elif event == 'failopenOrder' and isinstance(payload,dict):
            pending = self.pending()
            request_id=payload.get('requestId')
            if type(request_id) is not int:
                self.trading_halted=True
                self.research.event('UNATTRIBUTED_ORDER_REJECTION')
                return
            if not pending or request_id != pending[0]:
                return
            if pending:
                reason=payload.get('error','BROKER_REJECTED')
                reason=reason if isinstance(reason,str)and re.fullmatch(r'[A-Za-z0-9_ -]{1,80}',reason)else 'BROKER_REJECTED'
                with self.research.db:
                    self.research.db.execute("UPDATE demo_orders SET status='REJECTED',reason=? WHERE request_id=?",(reason,pending[0]))
                    self.plan.cancel_order(pending[0])
            self.trading_halted=True

    def _execution_check(self, now, reasons, receipt=None, decision=None, outcome='NO_TRADE'):
        receipt = receipt if isinstance(receipt,dict) else {}
        reasons = list(dict.fromkeys(reasons))
        prediction_id = receipt.get('prediction_id') if type(receipt.get('prediction_id')) is int else None
        asset = receipt.get('asset') if isinstance(receipt.get('asset'),str) else None
        key = (tuple(reasons),prediction_id,asset,outcome)
        if outcome=='NO_TRADE' and 0<=now-self._last_execution_check.get(key,-1e100)<60:
            return
        self._last_execution_check[key] = now
        if len(self._last_execution_check)>512:
            self._last_execution_check = {k:v for k,v in self._last_execution_check.items() if now-v<60}
        for reason in reasons:
            self.execution_counts[reason] = self.execution_counts.get(reason,0)+1
        packed = json.dumps(decision or {},allow_nan=False,sort_keys=True)
        if len(packed)>32000:
            packed = '{}'
        owned = not self.research.db.in_transaction
        source_key = receipt.get('source_key') if isinstance(receipt.get('source_key'),str) else None
        self.research.db.execute('''INSERT INTO execution_checks
            (ts,prediction_id,asset,outcome,reason_codes,decision_json,source_key) VALUES (?,?,?,?,?,?,?)''',
            (now,prediction_id,asset,outcome,json.dumps(reasons),packed,source_key))
        if owned:
            self.research.db.commit()

    def _refresh_external_market(self,asset,now):
        """Read the canonical collector's latest state; never subscribe or write it."""
        self.catalog.pop(asset,None);self.latest.pop(asset,None)
        try:
            market=self.signal_source_db.execute('''SELECT payout,available,time60,updated,connection_epoch
                FROM market_assets WHERE asset=?''',(asset,)).fetchone()
            quote=self.signal_source_db.execute('''SELECT ts,received,price FROM quotes
                WHERE asset=? AND kind='stream' ORDER BY ts DESC LIMIT 1''',(asset,)).fetchone()
        except sqlite3.Error:
            return 'SOURCE_MARKET_UNAVAILABLE'
        def finite(value):
            return type(value) in (int,float) and math.isfinite(value)
        if (not market or not all(finite(v) for v in (market[0],market[3],market[4])) or
                not 0<=market[0]<=100 or not 0<=market[4]<=market[3]<=now):
            return 'SOURCE_MARKET_UNAVAILABLE'
        if (not quote or not all(finite(v) for v in quote) or quote[2]<=0 or
                not market[4]<=quote[0]<=now or not quote[0]<=quote[1]<=now or
                now-quote[0]>3 or now-quote[1]>3):
            return 'SOURCE_STREAM_STALE'
        payout=market[0]
        if self.account_catalog:
            account=self.account_catalog.get(asset,{})
            if (not account.get('available') or not account.get('time60') or
                    not finite(account.get('payout')) or not 0<=account['payout']<=100):
                return 'BROKER_MARKET_UNAVAILABLE'
            payout=min(payout,account['payout'])
        self.catalog[asset]=dict(payout=payout,available=market[1]==1,time60=market[2]==1,
                                 updated=market[3],connection_epoch=market[4])
        self.latest[asset]=dict(asset=asset,ts=quote[0],received=quote[1],price=quote[2],kind='stream')
        return None

    def _receipt_ready(self, receipt, now, reserved_request_id=None):
        """Bind a confirmed delivery to this exact immutable source prediction."""
        from .signal_selection import is_currency_pair
        from .model_validation import MODEL,MODEL_VERSION
        source = self.signal_source_path
        expected = hashlib.sha256(str(source.resolve()).encode()).hexdigest()
        if not isinstance(receipt,dict) or receipt.get('source_key')!=expected:
            return 'RECEIPT_SOURCE_MISMATCH'
        if (type(receipt.get('prediction_id')) is not int or receipt['prediction_id']<=0 or
                type(receipt.get('telegram_message_id')) is not int or receipt['telegram_message_id']<=0 or
                not isinstance(receipt.get('delivery_batch'),str) or not 0<len(receipt['delivery_batch'])<=200 or
                not is_currency_pair(receipt.get('asset')) or receipt.get('direction') not in ('call','put')):
            return 'RECEIPT_INVALID'
        values = [receipt.get(name) for name in ('created','due','entry_ts','sent_at','payout')]
        if any(type(v) not in (int,float) or not math.isfinite(v) for v in values):
            return 'RECEIPT_INVALID'
        created,due,entry_ts,sent_at,payout = values
        if (not 0<=now-created<=self.max_entry_delay or not created<=sent_at<=now or due<=now or
                abs((due-created)-60)>0.000001 or not 0<=created-entry_ts<=5):
            return 'RECEIPT_STALE'
        decision = receipt.get('decision')
        if (not isinstance(decision,dict) or decision.get('eligible') is not True or
                not isinstance(decision.get('quality'),dict) or decision['quality'].get('eligible') is not True or
                not isinstance(decision.get('validation'),dict) or decision['validation'].get('eligible') is not True or
                decision.get('rule_version')!=MODEL_VERSION or receipt.get('model_version')!=MODEL_VERSION or
                receipt.get('model')!=MODEL):
            return 'RECEIPT_NOT_ELIGIBLE'
        row = self.signal_source_db.execute('''SELECT asset,model,created,due,entry_ts,direction,model_version
            FROM predictions WHERE id=?''',(receipt['prediction_id'],)).fetchone()
        if row != (receipt['asset'],MODEL,created,due,entry_ts,receipt['direction'],MODEL_VERSION):
            return 'RECEIPT_PREDICTION_MISMATCH'
        attempted = self.research.db.execute('SELECT request_id FROM demo_orders WHERE prediction_id=?',
                                             (receipt['prediction_id'],)).fetchone()
        if attempted and attempted[0]!=reserved_request_id:
            return 'PREDICTION_ALREADY_ATTEMPTED'
        if self.execution_source is not None:
            reason=self._refresh_external_market(receipt['asset'],now)
            if reason:
                return reason
        info = self.catalog.get(receipt['asset'],{})
        quote = self.latest.get(receipt['asset'])
        current_payout = info.get('payout')
        if (not info.get('available') or not info.get('time60') or
                type(current_payout) not in (int,float) or not math.isfinite(current_payout) or
                not self.min_payout<=current_payout<=100 or not self.min_payout<=payout<=100):
            return 'PAYOUT_OR_MARKET_UNAVAILABLE'
        if current_payout<payout:
            return 'PAYOUT_CHANGED_AFTER_SIGNAL'
        if (not quote or quote.get('kind')!='stream' or type(quote.get('ts')) not in (int,float) or
                not math.isfinite(quote['ts']) or not 0<=now-quote['ts']<=3):
            return 'EXECUTION_QUOTE_STALE'
        try:
            from .decision_quality import assess_market
            quality = assess_market(self.signal_source_db,receipt['asset'],receipt['direction'],created,entry_ts,now=now)
        except (ImportError,sqlite3.Error,ValueError,KeyError,TypeError):
            return 'EXECUTION_QUALITY_UNAVAILABLE'
        if not isinstance(quality,dict) or quality.get('eligible') is not True:
            return 'EXECUTION_QUALITY_FAILED'
        return None

    def _trade_confirmed_receipt(self, now, stake):
        if self.receipts is None:
            if self.receipt_path is None:
                self._execution_check(now,['RECEIPT_STORE_UNAVAILABLE'])
                return
            try:
                from .signal_receipts import ReceiptReader
                self.receipts = ReceiptReader(self.receipt_path)
            except (ImportError,OSError,sqlite3.Error,ValueError):
                self._execution_check(now,['RECEIPT_STORE_UNAVAILABLE'])
                return
        try:
            receipts = self.receipts.candidates(self.signal_source_path,now,max_age=self.max_entry_delay)
        except (OSError,sqlite3.Error,ValueError,TypeError):
            self._execution_check(now,['RECEIPT_STORE_UNAVAILABLE'])
            return
        if not receipts:
            self._execution_check(now,['NO_CONFIRMED_ELIGIBLE_SIGNAL'])
            return
        for receipt in receipts:
            reason = self._receipt_ready(receipt,now)
            if reason:
                self._execution_check(now,[reason],receipt)
                continue
            # Current clock is checked after independent quality reads and before
            # reserving a durable intent. Tests inject this clock, never a network.
            checked_at = time.time()
            reason = self._receipt_ready(receipt,checked_at)
            if reason:
                self._execution_check(checked_at,[reason],receipt)
                continue
            rid = secrets.randbelow(2**31-1)+1
            payload = order_payload(receipt['asset'],receipt['direction'],rid,demo_verified=self.demo_verified,
                amount=stake,progressive=self.plan.status()['mode']=='progressive',
                progression_stakes=self.plan.status()['steps'])
            db = self.research.db
            db.execute('BEGIN IMMEDIATE')
            try:
                self.last_risk = self.execution_guard.assess(stake,checked_at,self.balance)
                if not self.last_risk['allowed']:
                    self._execution_check(checked_at,self.last_risk['reasons'],receipt,self.last_risk)
                    db.commit()
                    return
                packed = json.dumps(receipt['decision'],sort_keys=True,allow_nan=False)
                if len(packed)>32000:
                    self._execution_check(checked_at,['DECISION_SNAPSHOT_TOO_LARGE'],receipt)
                    db.commit()
                    continue
                db.execute('''INSERT INTO demo_orders(request_id,asset,direction,amount,created,horizon,status,payout,
                    prediction_id,delivery_batch,message_id,signal_created,sent_at,intent_at,source_kind,decision_json,rule_version,forecast_due,runtime_run_id)
                    VALUES (?,?,?,?,?,60,'INTENT',?,?,?,?,?,?,?,?,?,?,?,?)''',
                    (rid,receipt['asset'],receipt['direction'],stake,checked_at,self.catalog[receipt['asset']]['payout'],
                     receipt['prediction_id'],receipt['delivery_batch'],receipt['telegram_message_id'],
                     receipt['created'],receipt['sent_at'],checked_at,'stream',packed,receipt['decision']['rule_version'],receipt['due'],self.runtime_id))
                self.plan.register_order(rid,stake)
                self._execution_check(checked_at,[],receipt,receipt['decision'],outcome='INTENT')
                db.commit()
            except sqlite3.IntegrityError:
                db.rollback()
                self._execution_check(time.time(),['PREDICTION_ALREADY_ATTEMPTED'],receipt)
                continue
            except Exception:
                db.rollback()
                raise
            request_at = time.time()
            reason = self._receipt_ready(receipt,request_at,reserved_request_id=rid)
            socket_at = time.time() if reason is None else request_at
            if (reason is not None or not 0<=socket_at-receipt['created']<=self.max_entry_delay or receipt['due']<=socket_at or
                    not self.demo_verified or self.opened is None or self.opened or self.trading_halted):
                with db:
                    db.execute("UPDATE demo_orders SET status='REJECTED',reason=? WHERE request_id=?",(reason or 'STALE_BEFORE_SOCKET',rid))
                    self.plan.cancel_order(rid)
                self._execution_check(socket_at,[reason or 'STALE_BEFORE_SOCKET'],receipt)
                return
            with db:
                db.execute('''UPDATE demo_orders SET order_sent_at=?,expected_order_due=?,expiry_offset_seconds=?
                    WHERE request_id=?''',(socket_at,socket_at+60,socket_at+60-receipt['due'],rid))
            final_at = time.time()
            quote = self.latest.get(receipt['asset'],{})
            if (not 0<=final_at-receipt['created']<=self.max_entry_delay or not 0<=final_at-quote.get('ts',-1e100)<=3 or
                    self.execution_source is not None and not 0<=final_at-quote.get('received',-1e100)<=3):
                with db:
                    db.execute("UPDATE demo_orders SET status='REJECTED',reason='STALE_BEFORE_SOCKET',order_sent_at=NULL,expected_order_due=NULL,expiry_offset_seconds=NULL WHERE request_id=?",(rid,))
                    self.plan.cancel_order(rid)
                self._execution_check(final_at,['STALE_BEFORE_SOCKET'],receipt)
                return
            self.last_order = final_at
            self.socket.send('42'+json.dumps(['openOrder',payload],separators=(',',':')))
            self.research.event('DEMO_ORDER_SENT')
            return

    def maybe_trade(self, now):
        pending=self.pending()
        if pending:
            if now-pending[2]>100 and pending[3]!='UNKNOWN':
                self.research.db.execute("UPDATE demo_orders SET status='UNKNOWN' WHERE request_id=?",(pending[0],))
                self.research.db.commit()
                self.trading_halted=True
                self.research.event('DEMO_OUTCOME_UNKNOWN')
            return
        stake=self.stake
        if (stake is None or not self.allow_demo_orders or self.trading_halted or not self.demo_verified
                or self.balance is None or self.balance < stake or self.opened is None or self.opened
                or now > self.deadline-120 or now-self.last_order<120):
            if self.require_receipts and self.allow_demo_orders:
                reason = ('DEMO_ACCOUNT_UNVERIFIED' if not self.demo_verified else
                          'EXTERNAL_OPEN_DEALS' if self.opened else 'EXECUTION_NOT_READY')
                self._execution_check(now,[reason])
            return
        count=self.research.db.execute('SELECT COUNT(*) FROM demo_orders').fetchone()[0]
        if count>=self.max_trades:return
        if self.require_receipts:
            self._trade_confirmed_receipt(now,stake)
            return
        for symbol in POOL[count%len(POOL):]+POOL[:count%len(POOL)]:
            info=self.catalog.get(symbol,{})
            quote=self.latest.get(symbol)
            if (not info.get('available') or not info.get('time60') or info.get('payout') is None
                    or info['payout']<self.min_payout or not quote or not 0<=now-quote['ts']<=3):continue
            signal=self.research.signal(symbol,now)
            if signal is None:continue
            rid=secrets.randbelow(2**31-1)+1
            payload=order_payload(symbol,signal['direction'],rid,demo_verified=self.demo_verified,
                                  amount=stake,progressive=self.plan.status()['mode']=='progressive',
                                  progression_stakes=self.plan.status()['steps'])
            # Durable intent BEFORE sending. The send is never replayed on failure.
            with self.research.db:
                self.research.db.execute('''INSERT INTO demo_orders
                    (request_id,asset,direction,amount,created,horizon,status,payout,runtime_run_id)
                    VALUES (?,?,?,?,?,60,'INTENT',?,?)''',(rid,symbol,signal['direction'],stake,now,info['payout'],self.runtime_id))
                self.plan.register_order(rid,stake)
            self.last_order=now
            self.socket.send('42'+json.dumps(['openOrder',payload],separators=(',',':')))
            self.research.event('DEMO_ORDER_SENT')
            break

    def checkpoint(self):
        now=time.time();db=self.research.db
        rows=db.execute('SELECT status,COUNT(*),COALESCE(SUM(profit),0) FROM demo_orders GROUP BY status').fetchall()
        staking=self.plan.status()
        summary={'at_utc':datetime.now(timezone.utc).isoformat(),'mode':'DEMO ONLY',
                 'state':self.state,'demo_balance_verified':self.demo_verified,
                 'runtime_id':self.runtime_id,'replay_rule_version':self.replay_rule_version,
                 'opened_deals_known':self.opened is not None,
                 'opened_deals_count':len(self.opened) if self.opened is not None else None,
                 'demo_balance':self.balance,'catalogue':len(self.catalog),
                 'available':sum(a['available']for a in self.catalog.values()),
                 'fresh_assets':sum(0<=now-q['ts']<=10 for q in self.latest.values()),
                 'quotes_inserted_this_run':self.research.total_quotes,
                 'orders':{s:{'count':n,'profit':p}for s,n,p in rows},
                 'trading_halted':self.trading_halted or staking['blocked'],'deadline_utc':self.deadline,
                 'pid':os.getpid(),'process_started_at':self.process_started_at,
                 'max_orders':self.max_trades,'stake':self.stake,'horizon':60,
                 'min_payout':self.min_payout,
                 'external_source':str(self.execution_source) if self.execution_source is not None else None,
                 'quotes_enabled':self.quotes_enabled,
                 'quote_source_mode':'collector_stream' if self.quotes_enabled else 'external_read_only',
                 'final_report_mode':'deferred' if self.defer_final_report else 'inline',
                 'staking':staking,
                 'execution':dict(require_confirmed_telegram=self.require_receipts,
                                  max_entry_delay_seconds=self.max_entry_delay,
                                  expiry_basis='forecast_created_plus_60_vs_order_attempt_plus_60',
                                  no_trade_counts=dict(self.execution_counts),last_risk=self.last_risk)}
        if self._managed_collector():
            summary['collector_connection']=dict(self.collector_link,
                connected_seconds=(round(max(0,time.monotonic()-self._link_start),1)
                    if self._link_start is not None else None))
        atomic_json(self.research.folder/'status.json',summary)
        atomic_json(self.research.folder/'summary.json',summary)
        self._last_checkpoint=now
        return summary

    def _managed_collector(self):
        return (self.defer_final_report and self.quotes_enabled and self.max_trades==0
                and not self.allow_demo_orders and self.execution_source is None)

    def _read_collector(self):
        # Single reader. Keep the peer's numeric status, never its free-form
        # reason, credentials or message contents. recv() hides close frames.
        op,raw=self.socket.recv_data()
        if op==websocket.ABNF.OPCODE_CLOSE:
            self.collector_link['last_peer_close']=int.from_bytes(raw[:2],'big') if len(raw)>=2 else None
            raise SocketEofError()
        if op==websocket.ABNF.OPCODE_TEXT:
            return raw.decode('utf-8') if isinstance(raw,bytes) else raw
        if op==websocket.ABNF.OPCODE_BINARY:
            return raw
        raise live.ProtocolError()

    def session(self):
        from .subscription_schedule import ACTION_INTERVAL,prioritize_subscriptions,receive_timeout
        self.demo_verified=False;self.balance=None;self.opened=None
        self.catalog={};self.latest={}
        self.account_catalog={}
        self.connection_epoch=time.time()
        self.research.invalidate_market_assets()
        config=live.configuration(self.har)  # literal demo endpoint + isDemo==1 enforced
        self.socket=websocket.create_connection(config.url,origin=config.origin,
            header={'User-Agent':config.user_agent},timeout=2,redirect_limit=0,http_no_proxy=[live.HOST])
        self.socket.settimeout(.25)
        decoder=Decoder();authenticated=False;namespace=sent_auth=False
        subscribed=set();actions=deque();next_action=0;next_history=0;history_requested=set()
        buffer=[];last_flush=time.monotonic();started=last_frame=time.monotonic()
        managed=self._managed_collector()
        if managed:
            self._link_start=started
            self.collector_link.update(connections=self.collector_link['connections']+1,
                                       keepalives_sent=0,engine_pings=0)
        next_keepalive=None
        last_maintenance=0
        last_fresh_quote=started
        try:
            while time.time()<self.deadline and not (self.research.folder/'stop.request').exists():
                now=time.time();mono=time.monotonic()
                if not authenticated and mono-started>15:raise live.AuthError()
                if mono-last_frame>40:raise FrameIdleError()
                if authenticated and self.quotes_enabled and subscribed and mono-last_fresh_quote>45:raise QuoteIdleError()
                if authenticated:
                    # The DEMO client uses an additional empty application
                    # heartbeat. It cannot stand in for frames, ticks or auth.
                    if managed and next_keepalive is not None and mono>=next_keepalive:
                        self.socket.settimeout(.25)
                        self.socket.send('42["ps"]')
                        self.collector_link['keepalives_sent']+=1
                        next_keepalive=time.monotonic()+COLLECTOR_KEEPALIVE_SECONDS
                    if self.quotes_enabled and self.catalog and not actions and not subscribed:
                        actions=deque(prioritize_subscriptions(s for s,a in self.catalog.items()if a['available']))
                    if self.quotes_enabled and actions and mono>=next_action:
                        symbol=actions.popleft()
                        self.socket.send('42'+json.dumps(['subscribeSymbol',symbol]));subscribed.add(symbol);next_action=mono+ACTION_INTERVAL
                    if self.quotes_enabled and mono>=next_history:
                        for symbol in POOL:
                            if symbol in subscribed and symbol not in history_requested:
                                self.socket.send('42'+json.dumps(['changeSymbol',{'asset':symbol,'period':60}]))
                                history_requested.add(symbol);next_history=mono+3;break
                    if mono-last_maintenance>=1:
                        # Latest quotes may still be buffered at the minute edge.
                        # Commit them before reading bars for this minute's signal.
                        if self.quotes_enabled and buffer:
                            self.research.add(buffer,now);buffer=[];last_flush=mono
                        if self.quotes_enabled:
                            if now<self.deadline-75:self.research.predict(self.latest,now)
                            self.research.evaluate(now)
                        self.maybe_trade(now)
                        last_maintenance=mono
                        if self.stop_after_first_close and self.research.db.execute(
                                "SELECT COUNT(*) FROM demo_orders WHERE status='CLOSED'").fetchone()[0]:
                            break
                if self.quotes_enabled and mono-last_flush>=2 and buffer:
                    self.research.add(buffer,now);buffer=[];last_flush=mono
                if now-self._last_checkpoint>=10:
                    self.checkpoint()
                    self.clock_monitor.poll(self.research.db,now,self.research.event)
                    if shutil.disk_usage(self.research.folder).free<2*1024**3:raise OSError('disk space')
                self.socket.settimeout(receive_timeout(time.monotonic(),next_action,bool(actions) and self.quotes_enabled))
                try:data=self._read_collector() if managed else self.socket.recv()
                except websocket.WebSocketTimeoutException:continue
                if not data:raise SocketEofError()
                last_frame=time.monotonic()
                if isinstance(data,str):
                    if data.startswith('0{')and not namespace:self.socket.send('40');namespace=True
                    elif data.startswith('40')and namespace and not sent_auth:self.socket.send(config.auth);sent_auth=True
                    elif data=='2':
                        self.socket.send('3')
                        if managed:self.collector_link['engine_pings']+=1
                    elif data.startswith('44'):raise live.AuthError()
                for event,payload in decoder.feed(data):
                    if event in ('errorauth','failauth'):raise live.AuthError()
                    if event=='successauth':
                        if managed and not authenticated:next_keepalive=time.monotonic()+1
                        authenticated=True;self.state='authenticated'
                    self.handle(event,payload,time.time())
                    if not authenticated:continue
                    if self.quotes_enabled and event=='updateAssets':
                        desired={s for s,a in self.catalog.items()if a['available']}
                        for symbol in subscribed-desired:self.socket.send('42'+json.dumps(['unSubscribeSymbol',symbol]))
                        subscribed.intersection_update(desired)
                        actions=deque(prioritize_subscriptions(desired-subscribed))
                    if self.quotes_enabled and event in ('updateStream','updateHistoryNewFast'):
                        quotes=live.quotes_from_event(event,payload,time.time(),offset=live.SOURCE_TIME_OFFSET)
                        quotes=[q for q in quotes if q['asset']in subscribed]
                        buffer.extend(quotes)
                        for q in quotes:
                            if q['kind']=='stream' and (q['asset']not in self.latest or q['ts']>self.latest[q['asset']]['ts']):
                                self.latest[q['asset']]=q;self.state='collecting'
                                if abs(time.time()-q['ts'])<=10:last_fresh_quote=time.monotonic()
        finally:
            try:
                if self.quotes_enabled and buffer:self.research.add(buffer,time.time())
            finally:
                connection,self.socket=self.socket,None
                if managed:
                    self.collector_link['last_disconnect_seconds']=round(max(0,time.monotonic()-started),1)
                    self._link_start=None
                try:
                    connection.close(timeout=0)
                finally:
                    # A received CLOSE can mark the client disconnected before
                    # close() runs, so always release its OS socket as well.
                    if managed:connection.shutdown()

    def run(self):
        failures=0
        try:
            while time.time()<self.deadline and not (self.research.folder/'stop.request').exists():
                session_started=time.monotonic()
                try:
                    self.state='connecting';self.checkpoint();self.session()
                    break
                except live.AuthError:
                    self.state='auth_required';self.research.event('AUTH_REQUIRED');break
                except Exception as error:
                    self.state='reconnecting'
                    # Exception TYPES only: no URLs, response bodies, tokens or headers.
                    self.research.event('SESSION_'+type(error).__name__[:50])
                    # Cap consecutive failed recoveries, not healthy sessions over the whole night.
                    # A restored stream must run for two minutes before replenishing this budget.
                    if (time.monotonic()-session_started>=120 and
                            ((self.execution_source is not None and self.demo_verified and self.opened is not None)
                             or any(0<=time.time()-q['ts']<=60 for q in self.latest.values()))):
                        failures=0
                    failures+=1
                    if failures>=20:self.state='failed';break
                    until=min(self.deadline,time.time()+min(60,2**min(failures,6)))
                    while time.time()<until:
                        if (self.research.folder/'stop.request').exists():break
                        time.sleep(.5)
            if self.state not in ('auth_required','failed'):self.state='finished'
        finally:
            try:
                if self.quotes_enabled:
                    self.research.evaluate(time.time())
                final_status=self.checkpoint()
                if not self.defer_final_report:
                    write_report(self.research.folder,self.research.db)
            finally:
                self.research.db.close()
                if self.signal_source_db is not self.research.db:
                    self.signal_source_db.close()
                if self.receipts is not None:
                    self.receipts.close()
            if self.defer_final_report:
                # This small request is published only after final writes and
                # DB closure. No report query belongs to the collector's exit.
                atomic_json(self.research.folder/'final_report_request.json',dict(
                    request_key=self.runtime_id,requested_at=time.time(),
                    collector_pid=os.getpid(),status=final_status))


def write_report(folder, db):
    """Use the shared offline report builder for every nightly summary."""
    from .night_report import build_report

    folder=Path(folder)
    status=None
    try:
        saved=json.loads((folder/'status.json').read_text(encoding='utf-8'))
        if isinstance(saved,dict):status=saved
    except (OSError,ValueError):
        pass
    report=build_report(db,status=status)
    temp=folder/'report.tmp'
    temp.write_text(report,encoding='utf-8')
    temp.replace(folder/'report.md')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--har',type=Path,required=True)
    parser.add_argument('--folder',type=Path,required=True)
    parser.add_argument('--deadline',type=float,required=True)
    parser.add_argument('--allow-demo-orders',action='store_true')
    parser.add_argument('--execution-source',type=Path,default=None,
                        help='Execute confirmed DEMO receipts from a separate read-only collector database')
    parser.add_argument('--max-trades',type=int,default=100)
    parser.add_argument('--defer-final-report',action='store_true',
                        help='Quote-only supervisor: queue the final report for a separate worker')
    parser.add_argument('--min-payout',type=float,default=70,
                        help='Minimum payout percentage for a new DEMO order, 0..100')
    parser.add_argument('--receipt-path',type=Path,default=None,
                        help='Read confirmed eligible SignalDesk Telegram receipts')
    parser.add_argument('--daily-loss-limit',type=float,default=40)
    parser.add_argument('--weekly-loss-limit',type=float,default=120)
    parser.add_argument('--drawdown-limit',type=float,default=40)
    parser.add_argument('--series-loss-limit',type=float,default=40)
    parser.add_argument('--reset-risk',action='store_true',
                        help='Explicit separate operator decision to reset stopped DEMO cash limits')
    staking_mode=parser.add_mutually_exclusive_group()
    staking_mode.add_argument('--stake',type=int,choices=DEMO_STAKES,default=1,
                              help='Explicitly authorized fixed virtual DEMO stake')
    staking_mode.add_argument('--progressive',action='store_true',
                              help='Persisted DEMO progression 1-3-9-27; saved profiles are preserved')
    parser.add_argument('--base-stake',type=int,choices=(1,10),default=None,
                        help='Explicit progressive profile base; switching requires resolved orders')
    parser.add_argument('--restart-progression',action='store_true',
                        help='Explicit separate decision to restart the saved progression')
    parser.add_argument('--stop-after-first-close',action='store_true')
    parser.add_argument('--hold-awake-until',type=float,default=0,
                        help='Keep system awake briefly for the scheduled report; display remains off')
    args=parser.parse_args()
    if args.defer_final_report and (args.allow_demo_orders or args.max_trades!=0 or args.execution_source is not None):
        parser.error('--defer-final-report requires quote-only mode and --max-trades 0')
    if args.execution_source is not None and not args.allow_demo_orders:
        parser.error('--execution-source requires explicitly authorized --allow-demo-orders')
    if not math.isfinite(args.min_payout) or not 0<=args.min_payout<=100:
        parser.error('--min-payout must be a finite percentage from 0 to 100')
    from .execution_guard import RiskLimits
    try:
        risk_limits = RiskLimits(args.daily_loss_limit,args.weekly_loss_limit,
                                 args.drawdown_limit,args.series_loss_limit)
    except ValueError:
        parser.error('DEMO cash limits must be finite positive amounts')
    if args.reset_risk and not args.allow_demo_orders:
        parser.error('A separate risk reset requires explicitly authorized DEMO order mode')
    if args.receipt_path is None:
        from .telegram_notify import data_folder
        args.receipt_path = data_folder()/'telegram'/'delivery.sqlite3'
    if args.base_stake is not None and not args.progressive:
        parser.error('An explicit profile base requires --progressive')
    if args.progressive:
        from .staking import progression_warning
        # The minimum accepted payout is the harshest case for break-even.
        print(progression_warning(args.base_stake or 1,
                                  args.min_payout/100 if args.min_payout>0 else 0.92),
              file=sys.stderr,flush=True)
    if args.restart_progression and (not args.progressive or not args.allow_demo_orders):
        parser.error('Explicit progressive demo trading is required for a separate restart decision')
    if not 0<=args.max_trades<=100 or not time.time()<args.deadline<=time.time()+12*3600:
        parser.error('Bounded deadline and 0..100 demo orders required')
    if args.hold_awake_until and not args.deadline<=args.hold_awake_until<=args.deadline+15*60:
        parser.error('Report delivery grace period must be within 15 minutes of the deadline')
    execution_lock=None
    if args.allow_demo_orders:
        from .telegram_notify import data_folder
        account_folder=data_folder();account_folder.mkdir(parents=True,exist_ok=True)
        execution_lock=InstanceLock(account_folder/'demo_execution.lock')
        if not execution_lock.acquire():
            parser.exit(1,'Another DEMO execution process is already running.\n')
    lock=InstanceLock(args.folder/'night.lock')
    if not lock.acquire():
        if execution_lock is not None:execution_lock.close()
        parser.exit(1,'Overnight research already running.\n')
    try:
        if os.name=='nt':ctypes.windll.kernel32.SetThreadExecutionState(0x80000001)
        NightSession(args.har,args.folder,args.deadline,args.allow_demo_orders,args.max_trades,
                     args.stop_after_first_close,stake=args.stake,progressive=args.progressive,
                     restart_progression=args.restart_progression,base_stake=args.base_stake,
                     min_payout=args.min_payout,receipt_path=args.receipt_path,risk_limits=risk_limits,
                     require_receipts=True,reset_risk=args.reset_risk,execution_source=args.execution_source,
                     defer_final_report=args.defer_final_report).run()
        while time.time()<args.hold_awake_until and not (args.folder/'stop.request').exists():
            time.sleep(min(5,args.hold_awake_until-time.time()))
    finally:
        if os.name=='nt':ctypes.windll.kernel32.SetThreadExecutionState(0x80000000)
        lock.close()
        if execution_lock is not None:
            execution_lock.close()


if __name__=='__main__':main()
