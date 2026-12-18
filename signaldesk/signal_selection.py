"""Pure, durable selection policy for three research signal series.

The source connection is read only. This module neither sends messages nor places
orders. Announced normal pairs activate after delivery acknowledgement. Declining
series finish after five accounted signal attempts; explicit grace_seconds keeps
the older timed policy. Historical statistics are not forecast probabilities.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import math
import re
import sqlite3

from .multiple_testing import break_even, wilson_lower_adjusted


MODEL = 'sma3_10_frozen'
SLOTS = 3
WARNING_SECONDS = 300
ADMISSION_RULE_VERSION = 'selection_positive_adjusted_ev_v1'
MOSCOW = timezone(timedelta(hours=3))
# ISO currency codes (plus offshore yuan). Assets must contain two currencies;
# metals, cryptocurrency symbols and stock tickers are deliberately absent.
CURRENCIES = frozenset('''AED AFN ALL AMD ANG AOA ARS AUD AWG AZN BAM BBD BDT BGN
 BHD BIF BMD BND BOB BRL BSD BTN BWP BYN BZD CAD CDF CHF CLP CNY CNH COP CRC CUP
 CVE CZK DJF DKK DOP DZD EGP ERN ETB EUR FJD FKP GBP GEL GHS GIP GMD GNF GTQ
 GYD HKD HNL HTG HUF IDR ILS INR IQD IRR ISK JMD JOD JPY KES KGS KHR KMF KPW
 KRW KWD KYD KZT LAK LBP LKR LRD LSL LYD MAD MDL MGA MKD MMK MNT MOP MRU
 MUR MVR MWK MXN MYR MZN NAD NGN NIO NOK NPR NZD OMR PAB PEN PGK PHP PKR PLN
 PYG QAR RON RSD RUB RWF SAR SBD SCR SDG SEK SGD SHP SLE SLL SOS SRD SSP STN
 SVC SYP SZL THB TJS TMT TND TOP TRY TTD TWD TZS UAH UGX USD UYU UZS VES VND
 VUV WST XAF XCD XOF XPF YER ZAR ZMW ZWG ZWL'''.split())


@dataclass(frozen=True)
class Notice:
    id: str
    kind: str
    text: str
    payload: dict


def is_currency_pair(asset):
    """Recognize the source's six-letter currency names and optional _otc."""
    if not isinstance(asset, str) or not re.fullmatch(r'[A-Za-z]{6}(?:_otc)?', asset, re.I):
        return False
    pair = asset[:6].upper()
    return pair[:3] in CURRENCIES and pair[3:] in CURRENCIES and pair[:3] != pair[3:]


def _number(value):
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def _payout(value):
    result = _number(value)
    return result if result is not None and 0 <= result <= 100 else None


def _catalog(db):
    try:
        rows = db.execute('SELECT asset,payout,available,time60,updated,connection_epoch FROM market_assets').fetchall()
    except sqlite3.OperationalError:
        return {}
    return {row[0]: dict(zip(('asset', 'payout', 'available', 'time60', 'updated', 'connection_epoch'), row))
            for row in rows if isinstance(row[0], str)}


def wilson_lower(wins, n):
    """Lower end of the two-sided 95% Wilson interval for observed WIN/LOSS."""
    if n <= 0:
        return 0.0
    z = 1.959963984540054
    rate = wins / n
    return (rate + z*z/(2*n) - z * math.sqrt(rate*(1-rate)/n + z*z/(4*n*n))) / (1 + z*z/n)


def _has_fresh_quote(db, asset, now, epoch):
    # An isolated historical-policy fixture need not contain a quotes table.
    # Live sources do: admission then requires a current-session stream quote.
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='quotes'").fetchone():
        return True
    try:
        row = db.execute("SELECT ts,received FROM quotes WHERE asset=? AND kind='stream' ORDER BY ts DESC LIMIT 1",
                         (asset,)).fetchone()
    except sqlite3.OperationalError:
        return False
    if not row:
        return False
    ts, received = _number(row[0]), _number(row[1])
    return (ts is not None and received is not None and 0 <= now-ts <= 10
            and 0 <= now-received <= 10 and ts >= epoch and received >= epoch)


def candidate_admission(adjusted_lower, payout):
    """Require positive adjusted binary-payout expectation for a new series.

    This descriptive admission guard never replaces the independent registered
    forward validation and market-quality checks before a forecast is delivered.
    """
    rate = _payout(payout)
    lower = (_number(adjusted_lower)
             if type(adjusted_lower) in (int, float) else None)
    reasons = []
    if rate is None or rate <= 0:
        reasons.append('ADMISSION_PAYOUT_UNAVAILABLE')
    if lower is None or not 0 <= lower <= 1:
        reasons.append('ADMISSION_ADJUSTED_BOUND_UNAVAILABLE')
    threshold = expected = None
    clears = False
    if not reasons:
        threshold = break_even(rate)
        expected = lower * (1 + rate / 100) - 1
        clears = lower > threshold and expected > 0
        if not clears:
            reasons.append('ADMISSION_NON_POSITIVE_ADJUSTED_EV')
    return dict(admission_rule_version=ADMISSION_RULE_VERSION,
                admission_eligible=not reasons, admission_reason_codes=reasons,
                wilson_lower_adj=lower if lower is not None and 0 <= lower <= 1 else None,
                score_adj=expected, break_even_win_rate=threshold,
                clears_break_even_adj=clears)


def rank_candidates(source_db, now, *, min_payout=92.0, min_samples=30,
                    max_samples=120, window_seconds=7200, diagnostics=None):
    """Rank eligible currencies deterministically using only known outcomes.

    At most the latest ``max_samples`` CLOSED predictions per currency are used;
    TIE and other non-WIN/LOSS outcomes never enter the hit-rate denominator.
    New candidates require strictly positive payout-weighted expectation using
    the multiple-testing-adjusted lower bound. The original descriptive score
    still orders admitted candidates. Optional diagnostics retain each tested
    history's admission evidence, including rejections; catalog/history filters
    run first. This does not constitute forward validation or a probability.
    Catalog rows have no arbitrary age limit: the source can push only changes.
    """
    catalog = _catalog(source_db)
    eligible = {asset: _payout(row['payout']) for asset, row in catalog.items()
                if is_currency_pair(asset) and row['available'] == 1 and row['time60'] == 1
                and _payout(row['payout']) is not None and _payout(row['payout']) >= min_payout
                and _number(row['updated']) is not None and float(row['updated']) <= now
                and _number(row['connection_epoch']) is not None and float(row['connection_epoch']) <= now
                and _has_fresh_quote(source_db, asset, now, float(row['connection_epoch']))}
    if not eligible:
        return []
    try:
        # A valid 60-second horizon cannot end before its creation window.
        # Give prediction_due(status,due) a lower bound as well as an upper
        # bound. Keep the exact creation and horizon checks, including epsilon.
        start = now-window_seconds
        rows = source_db.execute('''SELECT asset,outcome FROM predictions
            WHERE model=? AND status='CLOSED' AND created>=? AND created<=? AND due>=? AND due<=?
                AND ABS((due-created)-60)<=0.000001
            ORDER BY created DESC,id DESC''', (MODEL, start, now, start, now)).fetchall()
    except sqlite3.OperationalError:
        return []
    histories = {}
    for asset, outcome in rows:
        if asset not in eligible:
            continue
        history = histories.setdefault(asset, [])
        if len(history) < max_samples:
            history.append(outcome)
    result = []
    for asset, history in histories.items():
        wins, losses, ties = history.count('WIN'), history.count('LOSS'), history.count('TIE')
        n = wins + losses
        if n < min_samples:
            continue
        payout = eligible[asset]
        lower = wilson_lower(wins, n)
        result.append(dict(asset=asset, payout=payout, wins=wins, n=n, ties=ties,
                           hit_rate=wins/n, wilson_lower=lower,
                           score=lower*(1+payout/100)-1, model=MODEL))
    # Count the entire tested family BEFORE rejecting weak candidates. Otherwise
    # removing losers would reduce the correction and manufacture an admission.
    tests = len(result)
    for row in result:
        row['candidates_tested'] = tests
        row['wilson_lower_adj'] = wilson_lower_adjusted(row['wins'], row['n'], tests)
        row.update(candidate_admission(row['wilson_lower_adj'], row['payout']))
        if diagnostics is not None:
            diagnostics.append(dict(row))
    admitted = [row for row in result if row['admission_eligible']]
    return sorted(admitted, key=lambda row: (-row['score'], -row['payout'], -row['hit_rate'],
                                            -row['n'], row['asset']))


def plan_direction(source_db, asset, now):
    """Describe the current closed-bar SMA3/10 estimate, never a future entry."""
    result = dict(direction=None, direction_at=now)
    minute = int(now//60)*60
    try:
        rows = source_db.execute('''SELECT minute,c FROM bars WHERE asset=? AND minute<?
            ORDER BY minute DESC LIMIT 10''', (asset, minute)).fetchall()
    except sqlite3.OperationalError:
        return result
    if len(rows) != 10 or [row[0] for row in rows] != [minute-60-index*60 for index in range(10)]:
        return result
    closes = [_number(row[1]) for row in rows]
    if any(value is None or value <= 0 for value in closes):
        return result
    short, long = sum(closes[:3])/3, sum(closes)/10
    if abs(short-long)/long >= 0.000001:
        result['direction'] = 'call' if short > long else 'put'
    return result


class SelectionPolicy:
    """Persist a fixed three-slot plan in the caller's separate delivery DB."""

    def __init__(self, state_db, *, min_payout=92.0, min_samples=30,
                 max_samples=120, window_seconds=7200, grace_seconds=None, completion_signals=5):
        self.db = state_db
        self.options = dict(min_payout=min_payout, min_samples=min_samples,
                            max_samples=max_samples, window_seconds=window_seconds)
        self.count_mode = grace_seconds is None
        self.completion_signals = int(completion_signals)
        if self.completion_signals < 1:
            raise ValueError('completion_signals must be positive')
        self.grace_seconds = 0.0 if self.count_mode else float(grace_seconds)
        if not math.isfinite(self.grace_seconds) or self.grace_seconds < 0:
            raise ValueError('grace_seconds must be finite and nonnegative')
        self._ranking_cache = None
        self.last_admission = None
        self.candidate_validator = None
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS selection_state(id INTEGER PRIMARY KEY CHECK(id=1),payload TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS selection_notices(id TEXT PRIMARY KEY,kind TEXT NOT NULL,
                text TEXT NOT NULL,payload TEXT NOT NULL,status TEXT NOT NULL,sent_at REAL);
            CREATE TABLE IF NOT EXISTS selection_completion_attempts(attempt_id TEXT PRIMARY KEY,
                asset TEXT NOT NULL,series_id TEXT NOT NULL,status TEXT NOT NULL,created REAL NOT NULL,settled REAL);
        ''')
        row = self.db.execute('SELECT payload FROM selection_state WHERE id=1').fetchone()
        self.state = json.loads(row[0]) if row else dict(version=1, source_key=None,
            connection_epoch=None, slots={}, replacements={}, banned=[], next_notice=1)
        self.state.setdefault('replacements', {})
        self.state.setdefault('finishing', {})
        if row is None:
            self._save()
            self.db.commit()
        if self.count_mode:
            recovered = self.db.execute("UPDATE selection_completion_attempts SET status='UNKNOWN' WHERE status='RESERVED'").rowcount
            if recovered:
                recovered_at = self.db.execute('SELECT COALESCE(MAX(created),0) FROM selection_completion_attempts').fetchone()[0]
                for series_id, slot in list(self.state['finishing'].items()):
                    slot['completion_reserved'] = 0
                    if slot.get('completion_issued', 0) >= slot.get('completion_limit', self.completion_signals):
                        self._stop(series_id, 'completion_complete', recovered_at, ban=True, container='finishing', kind='closed')
                self._save()
                self.db.commit()
            self.db.commit()

    def _save(self):
        self.db.execute('INSERT OR REPLACE INTO selection_state(id,payload) VALUES (1,?)',
                        (json.dumps(self.state, sort_keys=True, allow_nan=False),))

    def _notice(self, kind, text, payload):
        notice_id = 'selection-' + str(self.state['next_notice'])
        self.state['next_notice'] += 1
        self.db.execute('INSERT INTO selection_notices(id,kind,text,payload,status) VALUES (?,?,?,?,?)',
                        (notice_id, kind, text, json.dumps(payload, sort_keys=True), 'PENDING'))
        return notice_id

    def pending_notices(self):
        return [Notice(row[0], row[1], row[2], json.loads(row[3])) for row in
                self.db.execute("SELECT id,kind,text,payload FROM selection_notices WHERE status='PENDING' ORDER BY rowid")]

    def confirm_notice(self, notice_id, sent_at):
        """Acknowledge Telegram success; never call this on an ambiguous send."""
        sent_at = _number(sent_at)
        if sent_at is None:
            raise ValueError('sent_at must be a finite timestamp')
        row = self.db.execute('SELECT kind,status FROM selection_notices WHERE id=?', (notice_id,)).fetchone()
        if not row or row[1] == 'CANCELLED':
            return False
        if row[1] == 'CONFIRMED':
            return True
        if row[0] == 'planned':
            plans = list(self.state['slots'].values()) + list(self.state['replacements'].values())
            slot = next((item for item in plans if item['notice_id'] == notice_id), None)
            if slot is None:
                return False
            slot['activation_at'] = sent_at if self.count_mode else math.ceil((sent_at + WARNING_SECONDS)/60)*60
        self.db.execute("UPDATE selection_notices SET status='CONFIRMED',sent_at=? WHERE id=?",
                        (sent_at, notice_id))
        self._save()
        self.db.commit()
        return True

    def _stop(self, slot_id, reason, now, *, ban, container='slots', kind='stopped'):
        slot = self.state[container].pop(slot_id)
        self.db.execute("UPDATE selection_notices SET status='CANCELLED' WHERE id=? AND kind='planned'",
                        (slot['notice_id'],))
        if slot.get('finish_notice_id'):
            self.db.execute("UPDATE selection_notices SET status='CANCELLED' WHERE id=? AND status='PENDING'",
                            (slot['finish_notice_id'],))
        if ban and slot['asset'] not in self.state['banned']:
            self.state['banned'].append(slot['asset'])
        payload = dict(asset=slot['asset'], slot=slot['slot'], reason=reason, stopped_at=now,
                       baseline_payout=slot['baseline_payout'], current_payout=slot['current_payout'],
                       phase=slot.get('phase', 'active'), finish_started=slot.get('finish_started'),
                       finish_until=slot.get('finish_until'))
        payload.update({key: slot.get(key) for key in ('series_id', 'completion_limit', 'completion_issued',
                                                       'completion_reserved', 'completion_confirmed')})
        reasons = dict(payout_decreased='выплата снизилась',
                       payout_below_minimum=f"выплата ниже минимальных {self.options['min_payout']:g}%",
                       unavailable='пара недоступна',
                       time60_unavailable='экспирация 60 секунд недоступна',
                       unknown='актуальные данные о паре отсутствуют', source_changed='источник изменился',
                       grace_complete='пять минут завершения закончились',
                       completion_complete='пять сигналов завершения учтены',
                       model_not_validated='требуется проверка новой версии модели')
        action = 'закрыта' if kind == 'closed' else 'остановлена сразу'
        tail = ('Остальные выбранные серии продолжаются.' if self.count_mode else
                'Остальные выбранные серии продолжаются. Замена начнётся только после нового предупреждения за 5 минут.')
        self._notice(kind, f"Серия {slot['asset']} {action}: {reasons[reason]}. {tail}", payload)

    def _begin_finishing(self, slot, now):
        if self.count_mode:
            slot.update(phase='finishing', finish_started=now, finish_until=None,
                        series_id=slot['notice_id'], completion_limit=self.completion_signals,
                        completion_issued=0, completion_reserved=0, completion_confirmed=0)
            payload = dict(slot, reason='payout_decreased', completion_remaining=self.completion_signals)
            slot['finish_notice_id'] = self._notice('finishing',
                f"Выплата {slot['asset']} снизилась. Серия завершится после ещё {self.completion_signals} сигналов. "
                'Новая пара добавляется отдельно после доставки объявления.', payload)
            return
        slot.update(phase='finishing', finish_started=now, finish_until=now+self.grace_seconds)
        payload = dict(asset=slot['asset'], slot=slot['slot'], reason='payout_decreased',
                       baseline_payout=slot['baseline_payout'], current_payout=slot['current_payout'],
                       phase='finishing', finish_started=now, finish_until=slot['finish_until'])
        when = datetime.fromtimestamp(slot['finish_until'], MOSCOW).strftime('%H:%M:%S') + ' МСК'
        slot['finish_notice_id'] = self._notice('finishing',
            f"Выплата {slot['asset']} снизилась до {slot['current_payout']:g}%. "
            f"Сигналы этой серии продолжаются ещё 5 минут, до {when}, в том числе при выплате ниже 92%. "
            'После этого серия закроется; предупреждение о замене отправляется отдельно.', payload)

    def _event_reason(self, payout, available, time60, highwater):
        if available != 1:
            return 'unavailable'
        if time60 != 1:
            return 'time60_unavailable'
        payout = _payout(payout)
        if payout is None:
            return 'unknown'
        if payout < highwater:
            return 'payout_decreased'
        return 'payout_below_minimum' if payout < self.options['min_payout'] else None

    def _refresh_record(self, source_db, catalog, slot, now, *, replacement):
        """Return (terminal reason, changed); finishing availability only pauses."""
        changed = False

        def observe(payout, available, time60):
            nonlocal changed
            reason = self._event_reason(payout, available, time60, slot['highwater_payout'])
            current = _payout(payout)
            decreased = current is not None and current < slot['highwater_payout']
            if slot['current_payout'] != current:
                slot['current_payout'] = current
                changed = True
            if current is not None and current > slot['highwater_payout']:
                slot['highwater_payout'] = current
                changed = True
            if slot.get('phase') == 'finishing':
                return None
            if (decreased and not replacement and (self.count_mode or self.grace_seconds > 0)
                    and slot['activation_at'] is not None and now >= slot['activation_at']):
                self._begin_finishing(slot, now)
                changed = True
                return None
            return reason

        try:
            events = source_db.execute('''SELECT rowid,payout,available,time60 FROM asset_payout_events
                WHERE rowid>? AND asset=? ORDER BY rowid''', (slot['event_cursor'], slot['asset'])).fetchall()
        except sqlite3.OperationalError:
            events = []
        for rowid, payout, available, time60 in events:
            reason = observe(payout, available, time60)
            slot['event_cursor'] = rowid
            changed = True
            if reason:
                return reason, changed

        row = catalog.get(slot['asset'])
        market_ready = False
        reason = None
        if not catalog:
            # A cleared catalogue denotes a reconnect, not a replacement.
            current = _payout(slot['current_payout'])
            if slot.get('phase') != 'finishing' and current is not None and current < self.options['min_payout']:
                reason = 'payout_below_minimum'
        elif row is None or _number(row['updated']) is None or float(row['updated']) > now:
            reason = 'unknown'
        elif _number(row['connection_epoch']) == self.state['connection_epoch']:
            reason = observe(row['payout'], row['available'], row['time60'])
            payout = _payout(row['payout'])
            known_available = payout is not None and row['available'] == 1 and row['time60'] == 1
            verified = slot.get('market_ready', False) and slot.get('ready_epoch') == self.state['connection_epoch']
            market_ready = not reason and known_available and (verified or _has_fresh_quote(
                source_db, slot['asset'], now, self.state['connection_epoch']))
        if slot.get('phase') == 'finishing':
            reason = None  # Unavailable/unknown pauses, without extending grace.
        ready_epoch = self.state['connection_epoch'] if market_ready else None
        if slot.get('market_ready') != market_ready or slot.get('ready_epoch') != ready_epoch:
            slot.update(market_ready=market_ready, ready_epoch=ready_epoch)
            changed = True
        return reason, changed

    def _plan(self, source_db, slot_id, metrics, now, event_top, *, replacement_for=None):
        metrics = dict(metrics)
        payout = metrics.pop('payout')
        earliest = now if self.count_mode else math.ceil((now+WARNING_SECONDS)/60)*60
        if replacement_for and not self.count_mode:
            earliest = max(earliest, replacement_for['finish_until'])
        payload = dict(metrics, baseline_payout=payout, current_payout=payout, slot=int(slot_id),
                       planned_at=now, earliest_activation_at=earliest,
                       **plan_direction(source_db, metrics['asset'], now))
        if replacement_for:
            payload['replacement_for'] = replacement_for['asset']
        when = datetime.fromtimestamp(earliest, MOSCOW).strftime('%H:%M') + ' МСК'
        text = (f"План серии: {metrics['asset']}, выплата {payout:g}%. "
                f"Исторический результат: {metrics['wins']}/{metrics['n']} ({metrics['hit_rate']:.1%}). "
                f"Начало не раньше {when} и через 5 минут после доставки предупреждения; "
                'замена ждёт закрытия предыдущей серии. Это статистика прошлых результатов. Торговые заявки не отправляются.')
        if self.count_mode:
            text = (f"Новая пара: {metrics['asset']}, выплата {payout:g}%. "
                    'Серия доступна после доставки объявления. '
                    f"История {metrics['wins']}/{metrics['n']}. Торговые заявки не отправляются.")
        notice_id = self._notice('planned', text, payload)
        return dict(payload, notice_id=notice_id, activation_at=None, highwater_payout=payout,
                    event_cursor=event_top, market_ready=True, ready_epoch=self.state['connection_epoch'],
                    phase='active', finish_started=None, finish_until=None)

    def refresh(self, source_db, source_key, now):
        """Reconcile three slots, fixed finishing deadlines and parallel warnings."""
        catalog = _catalog(source_db)
        epochs = [_number(row['connection_epoch']) for row in catalog.values()]
        epochs = [epoch for epoch in epochs if epoch is not None and epoch <= now]
        epoch = max(epochs) if epochs else self.state['connection_epoch']
        source_key = str(source_key)
        changed = False
        if self.state['source_key'] != source_key:
            for container in ('replacements', 'slots', 'finishing'):
                for slot_id in list(self.state[container]):
                    self._stop(slot_id, 'source_changed', now, ban=False, container=container, kind='closed')
            self.state.update(source_key=source_key, connection_epoch=epoch, banned=[])
            self._ranking_cache = None
            self.last_admission = None
            changed = True
        elif epochs and self.state['connection_epoch'] != epoch:
            self.state['connection_epoch'] = epoch
            self._ranking_cache = None
            self.last_admission = None
            changed = True
        try:
            event_top = source_db.execute('SELECT COALESCE(MAX(rowid),0) FROM asset_payout_events').fetchone()[0]
        except sqlite3.OperationalError:
            event_top = 0

        if self.count_mode:
            # An acknowledged announcement is sufficient in the count-based
            # mode, including announcements persisted by the previous version.
            for container in ('slots', 'replacements'):
                for slot in self.state[container].values():
                    ack = self.db.execute("SELECT sent_at FROM selection_notices WHERE id=? AND status='CONFIRMED'",
                                          (slot['notice_id'],)).fetchone()
                    if ack and ack[0] is not None and slot['activation_at'] != ack[0]:
                        slot['activation_at'] = ack[0]
                        changed = True
            for series_id, slot in list(self.state['finishing'].items()):
                _, updated = self._refresh_record(source_db, catalog, slot, now, replacement=False)
                changed |= updated

        # Validate a queued replacement BEFORE promotion, even if its ACK timer
        # has elapsed: a series that never started cannot earn finishing grace.
        for slot_id, slot in list(self.state['replacements'].items()):
            reason, updated = self._refresh_record(source_db, catalog, slot, now, replacement=True)
            changed |= updated
            if reason:
                self._stop(slot_id, reason, now, ban=True, container='replacements')
                changed = True
        for slot_id, slot in list(self.state['slots'].items()):
            if self.candidate_validator is not None and not slot.get('model_version'):
                self._stop(slot_id,'model_not_validated',now,ban=False)
                changed = True
                continue
            if self.count_mode and slot.get('phase') == 'finishing':
                if 'completion_limit' not in slot:
                    if slot.get('finish_notice_id'):
                        self.db.execute("UPDATE selection_notices SET status='CANCELLED' WHERE id=? AND status='PENDING'",
                                        (slot['finish_notice_id'],))
                    self._begin_finishing(slot, now)
                self.state['finishing'][slot['series_id']] = self.state['slots'].pop(slot_id)
                replacement = self.state['replacements'].pop(slot_id, None)
                if replacement:
                    self.state['slots'][slot_id] = replacement
                changed = True
                continue
            if not self.count_mode and slot.get('phase') == 'finishing' and now >= slot['finish_until']:
                self._stop(slot_id, 'grace_complete', now, ban=True, kind='closed')
                replacement = self.state['replacements'].pop(slot_id, None)
                if replacement:
                    self.state['slots'][slot_id] = replacement
                changed = True
                continue
            reason, updated = self._refresh_record(source_db, catalog, slot, now, replacement=False)
            changed |= updated
            if reason:
                self._stop(slot_id, reason, now, ban=True)
                changed = True
            elif self.count_mode and slot.get('phase') == 'finishing':
                self.state['finishing'][slot['series_id']] = self.state['slots'].pop(slot_id)
                changed = True

        targets = [str(index) for index in range(1, SLOTS+1)
                   if str(index) not in self.state['slots'] or
                   (self.state['slots'][str(index)].get('phase') == 'finishing'
                    and str(index) not in self.state['replacements'])]
        occupied = {slot['asset'] for container in ('slots', 'replacements', 'finishing') for slot in self.state[container].values()}
        candidates = []
        if targets:
            signature = sorted((asset, row['payout'], row['available'], row['time60'], row['connection_epoch'])
                               for asset, row in catalog.items())
            if (self._ranking_cache is None or not 0 <= now-self._ranking_cache[0] < 10
                    or signature != self._ranking_cache[2]):
                diagnostics = []
                ranked = rank_candidates(source_db, now, diagnostics=diagnostics, **self.options)
                reasons = {}
                for row in diagnostics:
                    for reason in row['admission_reason_codes']:
                        reasons[reason] = reasons.get(reason, 0) + 1
                self.last_admission = dict(as_of=now, rule_version=ADMISSION_RULE_VERSION,
                    candidates_tested=len(diagnostics), admitted=len(ranked),
                    rejected=len(diagnostics)-len(ranked), reason_counts=reasons,
                    reason_codes=[] if diagnostics else ['ADMISSION_NO_RANKABLE_CANDIDATES'],
                    scope='catalog_history_and_adjusted_EV_only_not_forward_authorization')
                self._ranking_cache = (now, ranked, signature)
            candidates = [dict(row) for row in self._ranking_cache[1]]
        candidates = [row for row in candidates if row['asset'] in catalog
                      and row['asset'] not in occupied and row['asset'] not in self.state['banned']
                      and _number(catalog[row['asset']]['connection_epoch']) == self.state['connection_epoch']
                      and _has_fresh_quote(source_db, row['asset'], now, self.state['connection_epoch'])]
        if self.candidate_validator is not None:
            qualified = []
            for row in candidates:
                evidence = self.candidate_validator(source_db,row,now)
                if evidence:
                    qualified.append(dict(row,**evidence))
            candidates = sorted(qualified,key=lambda row:(-row['score'],-row['payout'],-row['hit_rate'],row['asset']))
        for slot_id in targets:
            if not candidates:
                break
            old = self.state['slots'].get(slot_id)
            plan = self._plan(source_db, slot_id, candidates.pop(0), now, event_top, replacement_for=old)
            self.state['replacements' if old else 'slots'][slot_id] = plan
            changed = True
        if changed:
            self._save()
            self.db.commit()
        return self.pending_notices()

    def active(self, now):
        result = {}
        records = list(self.state['slots'].values()) + list(self.state['finishing'].values())
        for slot in records:
            payout = _payout(slot.get('current_payout'))
            if not slot.get('market_ready', False) or slot['activation_at'] is None or now < slot['activation_at'] or payout is None:
                continue
            finishing = slot.get('phase') == 'finishing'
            if finishing and self.count_mode and slot.get('completion_issued', 0) >= slot.get('completion_limit', self.completion_signals):
                continue
            if finishing and not self.count_mode and now >= slot['finish_until']:
                continue
            if not finishing and payout < self.options['min_payout']:
                continue
            result[slot['asset']] = dict(slot, phase='finishing' if finishing else 'active',
                                        finish_started=slot.get('finish_started'), finish_until=slot.get('finish_until'))
            if finishing and self.count_mode:
                result[slot['asset']]['completion_remaining'] = max(0, slot['completion_limit']-slot['completion_issued'])
        return result

    def signal_allowed(self, asset, now, attempt_id=None):
        if asset in self.active(now):
            return True
        if attempt_id is None:
            return False
        row = self.db.execute("SELECT series_id FROM selection_completion_attempts WHERE attempt_id=? AND asset=? AND status='RESERVED'",
                              (attempt_id, asset)).fetchone()
        slot = self.state['finishing'].get(row[0]) if row else None
        return bool(slot and slot.get('market_ready') and _payout(slot.get('current_payout')) is not None)

    def snapshot(self, now):
        admission = (dict(self.last_admission,
                          reason_counts=dict(self.last_admission['reason_counts']),
                          reason_codes=list(self.last_admission['reason_codes']))
                     if self.last_admission is not None else
                     dict(as_of=None, rule_version=ADMISSION_RULE_VERSION,
                          candidates_tested=0, admitted=0, rejected=0, reason_counts={},
                          reason_codes=['ADMISSION_NOT_EVALUATED'],
                          scope='catalog_history_and_adjusted_EV_only_not_forward_authorization'))
        return dict(source_key=self.state['source_key'], connection_epoch=self.state['connection_epoch'],
                    active=self.active(now), slots={key: dict(value) for key, value in self.state['slots'].items()},
                    replacements={key: dict(value) for key, value in self.state['replacements'].items()},
                    finishing={key: dict(value) for key, value in self.state['finishing'].items()},
                    banned=list(self.state['banned']), shortfall=SLOTS-len(self.state['slots']),
                    candidate_admission=admission)

    def reserve_completion(self, asset, series_id, attempt_id, now):
        """Durably reserve one finishing signal before the caller starts HTTP."""
        if not self.count_mode:
            return False
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            self.state = json.loads(self.db.execute('SELECT payload FROM selection_state WHERE id=1').fetchone()[0])
            existing = self.db.execute('SELECT asset,series_id,status FROM selection_completion_attempts WHERE attempt_id=?',
                                       (attempt_id,)).fetchone()
            if existing:
                return (existing == (asset, series_id, 'RESERVED')
                        and series_id in self.state.get('finishing', {})
                        and self.signal_allowed(asset, now, attempt_id=attempt_id))
            slot = self.state.get('finishing', {}).get(series_id)
            if not slot or slot['asset'] != asset or not self.signal_allowed(asset, now):
                return False
            slot['completion_issued'] += 1
            slot['completion_reserved'] = slot.get('completion_reserved', 0)+1
            self.db.execute('INSERT INTO selection_completion_attempts VALUES (?,?,?,?,?,NULL)',
                            (attempt_id, asset, series_id, 'RESERVED', now))
            self._save()
        return True

    def settle_completion(self, attempt_id, outcome, now):
        """Consume sent/ambiguous attempts; refund only a definite rejection."""
        statuses = dict(sent='SENT', unknown='UNKNOWN', rejected='REJECTED')
        if outcome not in statuses:
            raise ValueError('outcome must be sent, unknown or rejected')
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            self.state = json.loads(self.db.execute('SELECT payload FROM selection_state WHERE id=1').fetchone()[0])
            row = self.db.execute('SELECT series_id,status FROM selection_completion_attempts WHERE attempt_id=?',
                                  (attempt_id,)).fetchone()
            if not row:
                return False
            if row[1] != 'RESERVED':
                return row[1] == statuses[outcome]
            self.db.execute('UPDATE selection_completion_attempts SET status=?,settled=? WHERE attempt_id=?',
                            (statuses[outcome], now, attempt_id))
            slot = self.state.get('finishing', {}).get(row[0])
            if slot:
                slot['completion_reserved'] = max(0, slot.get('completion_reserved', 0)-1)
                if outcome == 'rejected':
                    slot['completion_issued'] -= 1
                elif outcome == 'sent':
                    slot['completion_confirmed'] += 1
                pending = self.db.execute("SELECT 1 FROM selection_completion_attempts WHERE series_id=? AND status='RESERVED' LIMIT 1",
                                          (row[0],)).fetchone()
                if slot['completion_issued'] >= slot['completion_limit'] and not pending:
                    self._stop(row[0], 'completion_complete', now, ban=True, container='finishing', kind='closed')
                self._save()
        return True

    def confirm_completion(self, attempt_id, now):
        return self.settle_completion(attempt_id, 'sent', now)

    def reject_completion(self, attempt_id, now):
        return self.settle_completion(attempt_id, 'rejected', now)
