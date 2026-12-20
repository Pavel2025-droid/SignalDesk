"""Three ordinary series, counted finishers, and one independent urgent alert.

This dispatcher reads market data only. All attempts and finishing reservations
are durable before HTTP. Unknown replies are never replayed.
"""
import hashlib
import json
from pathlib import Path

from . import telegram_notify as tg
from .delivery_limits import MultiPairLimiter
from .price_spikes import detect_spike, detect_live_spike
from .signal_selection import is_currency_pair, rank_candidates
from .adaptive_spikes import AdaptiveSpikeDetector
from . import candle2_observations as candle2


class MultiDispatcher:
    def __init__(self, owner):
        self.o = owner
        self.limiter = MultiPairLimiter(owner.store.db)
        self.migrated = set()
        self.adaptive_spikes = AdaptiveSpikeDetector()
        self.current_source = None
        self.candle2_limiter = None

    def _migrate(self, db, source, now):
        if source in self.migrated:
            return
        rows = self.o.store.db.execute('''SELECT batch,created,ids FROM deliveries WHERE source=?
            AND created>=? AND status IN ('SENT','UNKNOWN','SENDING','REJECTED')
            AND batch NOT LIKE 'multi:%' AND batch NOT LIKE 'urgent:%' ''', (source, now-65)).fetchall()
        for key, created, packed in rows:
            assets = []
            for pid in json.loads(packed):
                row = db.execute('SELECT asset FROM predictions WHERE id=?', (pid,)).fetchone()
                if row:
                    assets.append(row[0])
            for minute in (int(created//60), int(created//60)+1):
                self.limiter.reserve_pairs('legacy:'+key, assets, minute*60+.01)
        self.migrated.add(source)

    def _intent(self, key, source, signals):
        with self.o.store.db:
            row = self.o.store.db.execute('INSERT OR IGNORE INTO deliveries VALUES (?,?,?,?,?,NULL,NULL)',
                (key, source, json.dumps([s.id for s in signals]), self.o.clock(), 'SENDING'))
        return bool(row.rowcount)

    def _market(self, db, asset, now):
        row = db.execute('SELECT payout,available,time60,updated,connection_epoch FROM market_assets WHERE asset=?', (asset,)).fetchone()
        quote = db.execute("SELECT ts,received FROM quotes WHERE asset=? AND kind='stream' ORDER BY ts DESC LIMIT 1",
                           (asset,)).fetchone()
        return ((*row,*quote) if row and is_currency_pair(asset) and tg._number(row[0]) and 92<=row[0]<=100
                and tg._number(row[3]) and row[3]<=now and tg._number(row[4]) and row[4]<=row[3]
                and row[4]==self.o.policy.state.get('connection_epoch')
                and row[1]==1 and row[2]==1 and quote and
                all(tg._number(v) and row[4]<=v<=now and now-v<=5 for v in quote) else None)

    def _spike(self, db, asset, now):
        if self.o.require_validation:
            source = self.current_source or hashlib.sha256(
                str(Path(db.execute('PRAGMA database_list').fetchone()[2]).resolve()).encode()).hexdigest()
            observed = self.adaptive_spikes.detect(db,asset,now,source)
            return observed if observed and observed['direction']!='mixed' else None
        live = detect_live_spike(db, asset, now)
        if live and live['direction'] != 'mixed':
            return live
        if now % 60 <= tg.MAX_AGE:
            closed = detect_spike(db, asset, now)
            if closed and closed['direction'] != 'mixed':
                return closed
        return None

    def _candle2_enabled(self):
        return self.o.require_validation and (self.o.store.folder/'candle2_observations.enabled').is_file()

    def _urgent_spike(self, db, asset, now, market):
        if not self._candle2_enabled():
            return self._spike(db,asset,now)
        if not market or not 0<=now-market[3]<=candle2.PAYOUT_MAX_AGE:
            return None
        return candle2.detect(db,asset,now)

    def _urgent(self, db, now, active):
        candidates = []
        minute = int(now//60)
        two_minutes = self._candle2_enabled()
        if two_minutes and self.candle2_limiter is None:
            self.candle2_limiter = candle2.ObservationLimiter(self.o.store.db)
        if not two_minutes and self.o.store.db.execute('SELECT 1 FROM urgent_forecast_minutes WHERE minute=?', (minute,)).fetchone():
            return None
        banned = set(self.o.policy.state.get('banned', ()))
        try:
            rows = db.execute('SELECT asset FROM market_assets WHERE available=1 AND time60=1 AND payout>=92').fetchall()
        except Exception:
            return None
        for (asset,) in rows:
            market = None if asset in banned else self._market(db, asset, now)
            if not market:
                continue
            spike = self._urgent_spike(db, asset, now, market)
            if spike:
                if two_minutes:
                    if self.candle2_limiter.available(asset,spike['minute'],now):
                        candidates.append((False,-spike['ratio'],asset,spike))
                    continue
                if self.o.store.db.execute('SELECT 1 FROM urgent_forecast_bars WHERE asset=? AND bar_minute=?',
                        (asset,spike['minute'])).fetchone():
                    continue
                if self.o.store.db.execute('SELECT 1 FROM pair_forecast_minutes WHERE minute=? AND asset=?',
                        (minute,asset)).fetchone():
                    continue
                candidates.append((asset in active, -spike['range'], asset, spike))
        if not candidates:
            return None
        _, _, asset, spike = min(candidates, key=lambda item: item[:3])
        return asset, spike

    def _settle(self, attempts, outcome):
        for attempt in attempts.values():
            self.o.policy.settle_completion(attempt, outcome, self.o.clock())

    def _send(self, db, source, signals, *, urgent=None):
        o = self.o
        decisions = {}
        source_path = Path(db.execute('PRAGMA database_list').fetchone()[2])
        now = o.clock()
        signals = list(signals)
        had_candidates = bool(signals) or bool(urgent)
        assets = [s.asset for s in signals] + ([urgent[0]] if urgent else [])
        allowed_notifications = o.notification_decisions(source_path, assets, now)
        signals = [s for s in signals if allowed_notifications.get(s.asset, {}).get('eligible')]
        if urgent and not allowed_notifications.get(urgent[0], {}).get('eligible'):
            urgent = None
        if had_candidates and not signals and not urgent:
            return 0
        wait = o.next_send-now
        if wait>0:
            if wait>tg.MAX_AGE:
                return 0
            o.sleep(wait)
        now = o.clock()
        o.refresh_policy(db, source, now)
        active = o.policy.active(now)
        db.execute('BEGIN')
        try:
            signals = [s for s in signals if 0<=now-s.created<=tg.MAX_AGE and
                ((s.asset in active and s.created>=active[s.asset]['activation_at']) or
                 (urgent and s.asset==urgent[0] and self._market(db,s.asset,now))) and
                tg.fresh_market(db,s.asset,s.created,s.entry_ts,now)]
            if urgent:
                asset, original_spike = urgent
                market = self._market(db,asset,now)
                spike = self._urgent_spike(db,asset,now,market)
                if (not market or not spike or spike['minute']!=original_spike['minute']
                        or spike.get('candle2')!=original_spike.get('candle2')
                        or (spike.get('candle2') and spike['direction']!=original_spike['direction'])):
                    return 0
                signals = [s for s in signals if s.asset==asset]
                urgent = asset, spike
                if asset not in active and not spike.get('candle2'):
                    stats = next((v for v in rank_candidates(db,now,min_samples=1) if v['asset']==asset), {})
                    active[asset] = dict(stats,asset=asset,current_payout=market[0],phase='urgent',
                        wins=stats.get('wins',0),n=stats.get('n',0),hit_rate=stats.get('hit_rate'))
            if o.decision_gate is not None:
                approved = []
                for signal in signals:
                    decision = o.decision_gate.evaluate(db,source_path,signal,now,
                        active[signal.asset]['current_payout'],stage='candidate')
                    decisions[signal.id] = decision
                    if decision['eligible']:
                        approved.append(signal)
                signals = approved
            if not signals and not urgent:
                return 0
            spikes = {s.asset:(self._spike(db,s.asset,now) if o.require_validation else
                              detect_spike(db,s.asset,s.created)) for s in signals}
        finally:
            db.rollback()
        ids = [s.id for s in signals]
        identity = (source, int(now//60), ids, urgent[0] if urgent else None, urgent[1]['minute'] if urgent else None)
        key = ('urgent:' if urgent else 'multi:')+hashlib.sha256(json.dumps(identity).encode()).hexdigest()
        if not self._intent(key,source,signals):
            return 0
        reserved_at = o.clock()
        if urgent and urgent[1].get('candle2'):
            allowed = ([urgent[0]] if self.candle2_limiter.reserve(urgent[0],urgent[1]['minute'],reserved_at) else [])
        elif urgent:
            allowed = ([urgent[0]] if self.limiter.reserve_urgent(key,urgent[0],urgent[1]['minute'],reserved_at,
                forming=bool(urgent[1].get('forming'))) else [])
        else:
            allowed = self.limiter.reserve_pairs(key,[s.asset for s in signals],reserved_at)
        signals = [s for s in signals if s.asset in allowed]
        if not allowed:
            o.store.mark(key,'SKIPPED','PAIR_MINUTE_LIMIT')
            return 0
        attempts = {}
        for s in list(signals):
            item = active[s.asset]
            if item.get('phase')=='finishing':
                attempt = key+':'+s.asset
                if not o.policy.reserve_completion(s.asset,item['series_id'],attempt,o.clock()):
                    signals.remove(s)
                    continue
                attempts[s.asset] = attempt
                item = dict(item, completion_index=item.get('completion_issued',0)+1)
                active[s.asset] = item
        now = o.clock()
        if int(now//60)!=int(reserved_at//60):
            self._settle(attempts,'rejected')
            o.store.mark(key,'SKIPPED','MINUTE_CHANGED_DURING_CLAIM')
            return 0
        o.refresh_policy(db,source,now)
        current = o.policy.active(now)
        db.execute('BEGIN')
        try:
            fresh = []
            for s in signals:
                if ((o.policy.signal_allowed(s.asset,now,attempt_id=attempts.get(s.asset)) or
                        (urgent and s.asset==urgent[0] and active[s.asset].get('phase')=='urgent'))
                        and 0<=now-s.created<=tg.MAX_AGE and tg.fresh_market(db,s.asset,s.created,s.entry_ts,now)):
                    item = current.get(s.asset, active[s.asset])
                    updates = ({'completion_index':active[s.asset]['completion_index']}
                               if 'completion_index' in active[s.asset] else {})
                    active[s.asset] = dict(item, **updates)
                    fresh.append(s)
            signals = fresh
            if o.decision_gate is not None:
                approved = []
                for signal in signals:
                    decision = o.decision_gate.evaluate(db,source_path,signal,now,
                        active[signal.asset]['current_payout'],stage='before_request')
                    decisions[signal.id] = decision
                    if decision['eligible']:
                        approved.append(signal)
                signals = approved
            if urgent:
                market = self._market(db,urgent[0],now)
                spike = self._urgent_spike(db,urgent[0],now,market)
                if (not market or not spike or spike['minute']!=urgent[1]['minute']
                        or spike.get('candle2')!=urgent[1].get('candle2')
                        or (spike.get('candle2') and spike['direction']!=urgent[1]['direction'])):
                    signals = []
                    urgent = None
                elif signals:
                    spikes[urgent[0]] = spike
                elif spike.get('candle2'):
                    text = candle2.message(tg.asset_label(urgent[0]),spike,market[0],now)
                else:
                    text = (f'{tg.asset_label(urgent[0])} {spike["marker"]} · скачок свечи'
                            f'\nВыплата {market[0]:g}% · размах {spike["range"]:.3f}'
                            + ('\nПрогноз не допущен' if decisions else '\nПрогноз не сформирован'))
            if signals:
                text = tg.selected_message(signals,active,spikes)
        finally:
            db.rollback()
        valid_assets = {s.asset for s in signals}
        for asset in list(attempts):
            if asset not in valid_assets:
                o.policy.reject_completion(attempts.pop(asset),o.clock())
        if not signals and not urgent:
            o.store.mark(key,'SKIPPED','STALE_OR_STOPPED')
            return 0
        o.store.trim_claim(key,signals)
        request_at = o.clock()
        if urgent:
            # Observations have no prediction timestamp to enforce MAX_AGE.
            # Recheck their stream and candle after durable claims as well.
            db.execute('BEGIN')
            try:
                market_snapshot = self._market(db,urgent[0],request_at)
                current_spike = self._urgent_spike(db,urgent[0],request_at,market_snapshot)
                urgent_ready = bool(market_snapshot and current_spike
                    and current_spike['minute']==urgent[1]['minute']
                    and current_spike.get('candle2')==urgent[1].get('candle2')
                    and (not current_spike.get('candle2') or current_spike['direction']==urgent[1]['direction']))
            finally:
                db.rollback()
            actual_request_at = o.clock()
            urgent_ready = urgent_ready and all(0<=actual_request_at-t<=5 for t in market_snapshot[-2:])
            if not urgent_ready:
                self._settle(attempts,'rejected')
                o.store.mark(key,'SKIPPED','URGENT_STALE_BEFORE_REQUEST')
                return 0
        request_at = o.clock()
        assets = [s.asset for s in signals] + ([urgent[0]] if urgent else [])
        allowed_notifications = o.notification_decisions(source_path, assets, request_at)
        if any(not allowed_notifications.get(a, {}).get('eligible') for a in assets):
            self._settle(attempts, 'rejected')
            o.store.mark(key, 'SKIPPED', 'NOTIFICATION_PAUSED_BEFORE_REQUEST')
            return 0
        if (int(request_at//60)!=int(reserved_at//60) or
                any(not 0<=request_at-s.created<=tg.MAX_AGE or
                    not (o.policy.signal_allowed(s.asset,request_at,attempt_id=attempts.get(s.asset)) or
                         (urgent and s.asset==urgent[0] and active[s.asset].get('phase')=='urgent')) for s in signals)):
            self._settle(attempts,'rejected')
            o.store.mark(key,'SKIPPED','LATE_BEFORE_REQUEST')
            return 0
        if urgent and urgent[1].get('candle2'):
            if request_at>=current_spike['end'] or request_at-market_snapshot[3]>candle2.PAYOUT_MAX_AGE:
                o.store.mark(key,'SKIPPED','CANDLE2_EXPIRED')
                return 0
            text = candle2.message(tg.asset_label(urgent[0]),current_spike,market_snapshot[0],request_at)
        o.next_send = request_at+1.1
        http_started = o.http_monotonic()
        try:
            result = o.client.call('sendMessage',{'chat_id':o.chat_id,'text':text,
                'allow_paid_broadcast':False,'link_preview_options':{'is_disabled':True}})
            if not isinstance(result,dict) or type(result.get('message_id')) is not int or result['message_id'] <= 0:
                raise tg.TelegramError('TELEGRAM_SEND_RESPONSE_INVALID',uncertain=True)
        except tg.TelegramError as error:
            o.store.timing(key, request_at, o.clock(), max(0, o.http_monotonic()-http_started),
                'UNKNOWN' if error.uncertain else 'REJECTED')
            self._settle(attempts,'unknown' if error.uncertain else 'rejected')
            o.store.mark(key,'UNKNOWN' if error.uncertain else 'REJECTED',error.code)
            if error.retry_after:
                o.next_send=o.clock()+error.retry_after
            if error.code in ('TELEGRAM_HTTP_400','TELEGRAM_HTTP_401','TELEGRAM_HTTP_403','TELEGRAM_HTTP_404'):
                raise
            return 0
        o.store.timing(key, request_at, o.clock(), max(0, o.http_monotonic()-http_started), 'SENT')
        o.store.mark(key,'SENT',message_id=result['message_id'])
        if o.decision_gate is not None and signals:
            from .signal_receipts import publish_receipts
            publish_receipts(o.store.db,db,source_path,signals,decisions,batch=key,
                message_id=result['message_id'],sent_at=o.clock(),metrics=active)
        self._settle(attempts,'sent')
        return len(signals) if signals else 1

    def poll(self, path):
        o = self.o
        source = hashlib.sha256(str(Path(path).resolve()).encode()).hexdigest()
        self.current_source = source
        db = tg.open_source(path)
        try:
            self._migrate(db,source,o.clock())
            cursor = o.store.cursor(source,db)
            o.refresh_policy(db,source,o.clock())
            active = o.policy.active(o.clock())
            db.execute('BEGIN')
            try:
                high, all_signals = tg.read_signals(db,cursor,o.clock(),defer_unready=False)
                urgent = self._urgent(db,o.clock(),active)
            finally:
                db.rollback()
            o.store.claim(source,high,[],o.clock())
            sent = 0
            if urgent:
                urgent_signals = ([] if urgent[1].get('candle2') else [s for s in all_signals if s.asset==urgent[0]])
                sent += self._send(db,source,urgent_signals,urgent=urgent)
            # Initial/replacement announcements unlock normal slots immediately.
            o.dispatch_notices(o.refresh_policy(db,source,o.clock()))
            normal = [s for s in all_signals if s.asset in o.policy.active(o.clock())]
            sent += self._send(db,source,normal)
            o.dispatch_notices(o.refresh_policy(db,source,o.clock()))
            return sent
        finally:
            db.close()
