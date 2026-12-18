"""Synthetic SQLite policy checks; no broker, network, Telegram or orders."""
import math
import json
import sqlite3
import unittest

from signaldesk.signal_selection import (
    MODEL, SelectionPolicy, is_currency_pair, plan_direction, rank_candidates, wilson_lower,
)


SCHEMA = '''
CREATE TABLE predictions(id INTEGER PRIMARY KEY,asset TEXT,model TEXT,created REAL,
 due REAL,status TEXT,outcome TEXT);
CREATE TABLE market_assets(asset TEXT PRIMARY KEY,payout REAL,available INTEGER,
 time60 INTEGER,updated REAL,connection_epoch REAL);
CREATE TABLE asset_payout_events(asset TEXT,ts REAL,payout REAL,available INTEGER,time60 INTEGER);
'''
PAIRS = ('EURUSD', 'GBPUSD', 'USDJPY', 'AUDUSD', 'USDCAD', 'NZDUSD')


class SelectionTests(unittest.TestCase):
    def setUp(self):
        self.now = 10000.0
        self.source = sqlite3.connect(':memory:')
        self.state = sqlite3.connect(':memory:')
        self.addCleanup(self.source.close)
        self.addCleanup(self.state.close)
        self.source.executescript(SCHEMA)
        self.policy = SelectionPolicy(self.state, grace_seconds=0)

    def asset(self, asset, wins=24, n=30, payout=95, **overrides):
        values = dict(payout=payout, available=1, time60=1, updated=1., connection_epoch=1.)
        values.update(overrides)
        self.source.execute('INSERT OR REPLACE INTO market_assets VALUES (?,?,?,?,?,?)',
                            (asset, *values.values()))
        for index in range(n):
            self.prediction(asset, 'WIN' if index < wins else 'LOSS', created=self.now-60-index)

    def prediction(self, asset, outcome='WIN', **overrides):
        values = dict(model=MODEL, created=self.now-100, due=None, status='CLOSED', outcome=outcome)
        values.update(overrides)
        if values['due'] is None:
            values['due'] = values['created'] + 60
        self.source.execute('INSERT INTO predictions(asset,model,created,due,status,outcome) VALUES (?,?,?,?,?,?)',
                            (asset, *values.values()))

    def populate(self, count=4):
        for index, asset in enumerate(PAIRS[:count]):
            self.asset(asset, wins=29-index)

    def refresh(self, now=None, key='source'):
        return self.policy.refresh(self.source, key, self.now if now is None else now)

    def start(self):
        notices = self.refresh()
        for notice in notices:
            self.policy.confirm_notice(notice.id, self.now)
        return math.ceil((self.now+300)/60)*60

    def change(self, asset, payout, *, available=1, time60=1, ts=None):
        self.source.execute('UPDATE market_assets SET payout=?,available=?,time60=? WHERE asset=?',
                            (payout, available, time60, asset))
        self.source.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)',
                            (asset, self.now if ts is None else ts, payout, available, time60))

    def test_no_ack_means_no_series_even_after_wait(self):
        self.populate()
        notices = self.refresh()
        self.assertEqual(len(notices), 3)
        self.assertTrue(all(notice.kind == 'planned' for notice in notices))
        self.assertEqual(self.policy.active(self.now+100000), {})
        self.assertEqual(len(self.policy.snapshot(self.now)['slots']), 3)

    def test_actual_ack_starts_a_full_five_minute_wait_rounded_up(self):
        self.populate()
        notice = self.refresh()[0]
        ack = self.now + 121.25
        self.assertTrue(self.policy.confirm_notice(notice.id, ack))
        activation = math.ceil((ack+300)/60)*60
        self.assertEqual(self.policy.active(activation-0.01), {})
        active = self.policy.active(activation)
        self.assertEqual(list(active), [notice.payload['asset']])
        self.assertGreaterEqual(active[notice.payload['asset']]['activation_at']-ack, 300)
        self.policy.confirm_notice(notice.id, ack+999)
        self.assertEqual(self.policy.active(activation)[notice.payload['asset']]['activation_at'], activation)

    def test_restart_preserves_unacknowledged_and_confirmed_plans(self):
        self.populate()
        notices = self.refresh()
        self.policy.confirm_notice(notices[0].id, self.now)
        restarted = SelectionPolicy(self.state, grace_seconds=0)
        self.assertEqual([notice.id for notice in restarted.pending_notices()], [notice.id for notice in notices[1:]])
        self.assertEqual(restarted.active(self.now+299), {})
        self.assertEqual(list(restarted.active(self.now+360)), [notices[0].payload['asset']])
        restarted.refresh(self.source, 'source', self.now+1)
        self.assertEqual(len(restarted.snapshot(self.now)['slots']), 3)

    def test_any_drop_stops_only_that_pair_and_replacement_waits(self):
        self.populate()
        activation = self.start()
        self.change('EURUSD', 94.9999)
        notices = self.refresh(activation)
        active = self.policy.active(activation)
        self.assertEqual(set(active), {'GBPUSD', 'USDJPY'})
        self.assertIn('EURUSD', self.policy.snapshot(activation)['banned'])
        stopped = next(notice for notice in notices if notice.kind == 'stopped')
        replacement = next(notice for notice in notices if notice.kind == 'planned')
        self.assertEqual(stopped.payload['reason'], 'payout_decreased')
        self.assertEqual(replacement.payload['asset'], 'AUDUSD')
        self.policy.confirm_notice(replacement.id, activation)
        self.assertNotIn('AUDUSD', self.policy.active(activation+299))
        self.assertEqual(len(self.policy.active(activation+360)), 3)
        self.policy.confirm_notice(stopped.id, activation)
        self.assertEqual(self.policy.pending_notices(), [])

    def test_journal_catches_drop_and_recovery_between_polls(self):
        self.populate()
        activation = self.start()
        self.change('EURUSD', 91)
        self.change('EURUSD', 95)
        self.refresh(activation)
        self.assertNotIn('EURUSD', self.policy.active(activation))
        self.assertIn('EURUSD', self.policy.snapshot(activation)['banned'])
        self.change('EURUSD', 100)
        self.refresh(activation+100)
        self.assertNotIn('EURUSD', {row['asset'] for row in self.policy.snapshot(activation)['slots'].values()})

    def test_rise_then_smaller_drop_also_stops_series(self):
        self.populate()
        activation = self.start()
        self.change('EURUSD', 98)
        self.refresh(activation)
        self.assertEqual(self.policy.active(activation)['EURUSD']['current_payout'], 98)
        self.change('EURUSD', 97)
        self.refresh(activation+1)
        self.assertNotIn('EURUSD', self.policy.active(activation+1))

    def test_journal_is_ordered_by_rowid_even_when_timestamps_repeat_or_reverse(self):
        self.populate()
        activation = self.start()
        self.change('EURUSD', 98, ts=self.now+10000)
        self.change('EURUSD', 97, ts=1)
        self.change('EURUSD', 99, ts=1)
        self.refresh(activation)
        self.assertNotIn('EURUSD', self.policy.active(activation))

    def test_pending_drop_cancels_plan_before_ack_and_survives_restart(self):
        self.populate()
        old = self.refresh()[0]
        self.change(old.payload['asset'], 94)
        self.refresh(self.now+1)
        restarted = SelectionPolicy(self.state, grace_seconds=0)
        self.assertFalse(restarted.confirm_notice(old.id, self.now+2))
        self.assertEqual(restarted.active(self.now+10000), {})
        self.assertIn(old.payload['asset'], restarted.snapshot(self.now)['banned'])

    def test_unknown_unavailable_and_missing_sixty_seconds_end_and_ban(self):
        self.populate()
        activation = self.start()
        self.source.execute("DELETE FROM market_assets WHERE asset='EURUSD'")
        self.change('GBPUSD', 95, available=0)
        self.change('USDJPY', 95, time60=0)
        self.refresh(activation)
        self.assertEqual(self.policy.active(activation), {})
        self.assertEqual(set(self.policy.snapshot(activation)['banned']), set(PAIRS[:3]))

    def test_reconnect_pauses_until_new_session_quotes_without_restarting_warning(self):
        self.source.execute('CREATE TABLE quotes(asset TEXT,ts REAL,received REAL,kind TEXT,PRIMARY KEY(asset,ts))')
        self.populate(3)
        self.source.executemany('INSERT INTO quotes VALUES (?,?,?,?)',
                                [(asset, self.now, self.now, 'stream') for asset in PAIRS[:3]])
        activation = self.start()
        old_slots = self.policy.snapshot(self.now)['slots']
        self.source.execute('DELETE FROM market_assets')
        self.assertEqual(self.refresh(self.now+180), [])
        self.assertEqual(self.policy.active(self.now+1000), {})
        self.assertEqual(self.policy.snapshot(self.now)['banned'], [])
        self.assertEqual(set(self.policy.snapshot(self.now)['slots']), set(old_slots))
        for asset in PAIRS[:3]:
            self.source.execute('INSERT INTO market_assets VALUES (?,95,1,1,?,?)',
                                (asset, self.now+180, self.now+180))
        self.assertEqual(self.refresh(self.now+181), [])
        self.assertEqual(self.policy.active(self.now+1000), {})
        self.source.executemany('INSERT INTO quotes VALUES (?,?,?,?)',
                                [(asset, self.now+182, self.now+182, 'stream') for asset in PAIRS[:3]])
        self.assertEqual(self.refresh(self.now+182), [])
        slots = self.policy.snapshot(self.now)['slots']
        for slot_id, slot in slots.items():
            self.assertEqual(slot['notice_id'], old_slots[slot_id]['notice_id'])
            self.assertEqual(slot['activation_at'], activation)
            self.assertEqual(slot['highwater_payout'], old_slots[slot_id]['highwater_payout'])
            self.assertEqual(slot['event_cursor'], old_slots[slot_id]['event_cursor'])
        self.assertEqual(self.policy.active(activation-0.01), {})
        self.assertEqual(len(self.policy.active(activation)), 3)

    def test_same_source_epoch_change_preserves_confirmed_slots_and_timer(self):
        self.populate(3)
        activation = self.start()
        original = self.policy.snapshot(self.now)['slots']
        self.source.execute('UPDATE market_assets SET connection_epoch=?,updated=?', (activation, activation))
        notices = self.refresh(activation)
        self.assertEqual(notices, [])
        self.assertEqual(len(self.policy.active(activation)), 3)
        self.assertEqual({slot['notice_id'] for slot in self.policy.snapshot(self.now)['slots'].values()},
                         {slot['notice_id'] for slot in original.values()})
        self.assertTrue(all(slot['activation_at'] == activation for slot in self.policy.active(activation).values()))

    def test_reconnect_payout_dip_and_recovery_still_ends_only_affected_pair(self):
        self.populate()
        activation = self.start()
        self.source.execute('UPDATE market_assets SET connection_epoch=?,updated=?', (activation, activation))
        self.change('EURUSD', 94)
        self.change('EURUSD', 95)
        notices = self.refresh(activation)
        self.assertEqual(set(self.policy.active(activation)), {'GBPUSD', 'USDJPY'})
        self.assertIn('EURUSD', self.policy.snapshot(activation)['banned'])
        self.assertTrue(any(notice.kind == 'stopped' and notice.payload['asset'] == 'EURUSD' for notice in notices))
        self.assertTrue(any(notice.kind == 'planned' and notice.payload['asset'] == 'AUDUSD' for notice in notices))

    def test_legacy_persisted_slot_migrates_readiness_without_changing_ack_or_ids(self):
        self.populate(3)
        activation = self.start()
        persisted = json.loads(self.state.execute('SELECT payload FROM selection_state').fetchone()[0])
        for slot in persisted['slots'].values():
            slot.pop('market_ready', None)
        self.state.execute('UPDATE selection_state SET payload=?', (json.dumps(persisted),))
        self.state.commit()
        self.policy = SelectionPolicy(self.state, grace_seconds=0)
        self.assertEqual(self.policy.active(activation), {})
        self.source.execute('UPDATE market_assets SET connection_epoch=?,updated=?', (activation, activation))
        self.assertEqual(self.refresh(activation), [])
        self.assertEqual(len(self.policy.active(activation)), 3)
        for slot_id, slot in self.policy.snapshot(activation)['slots'].items():
            self.assertEqual(slot['notice_id'], persisted['slots'][slot_id]['notice_id'])
            self.assertEqual(slot['activation_at'], persisted['slots'][slot_id]['activation_at'])

    def test_source_key_change_resets_ban_but_not_warning_wait(self):
        self.populate(3)
        activation = self.start()
        self.change('EURUSD', 94)
        self.refresh(activation)
        self.assertIn('EURUSD', self.policy.snapshot(activation)['banned'])
        notices = self.refresh(activation+1, key='other-source')
        self.assertEqual(self.policy.snapshot(activation)['banned'], [])
        self.assertEqual(self.policy.active(activation+1000), {})
        self.assertTrue(any(notice.kind == 'planned' and notice.payload['asset'] == 'EURUSD' for notice in notices))

    def test_no_fourth_pair_and_no_churn_when_ranking_changes(self):
        self.populate()
        activation = self.start()
        original = self.policy.active(activation)
        self.source.execute("UPDATE predictions SET outcome='WIN' WHERE asset='AUDUSD'")
        changes = self.state.total_changes
        self.assertEqual(self.refresh(activation), [])
        self.assertEqual(set(self.policy.active(activation)), set(original))
        self.assertEqual(self.state.total_changes, changes)
        self.assertEqual(len(self.policy.snapshot(activation)['slots']), 3)

    def test_catalog_is_change_pushed_without_five_minute_ttl(self):
        self.populate(1)
        self.source.execute('UPDATE market_assets SET updated=1')
        self.assertEqual(len(self.refresh()), 1)
        self.assertEqual(self.policy.snapshot(self.now)['shortfall'], 2)

    def test_source_database_is_not_mutated(self):
        self.populate()
        before = list(self.source.iterdump())
        self.refresh()
        self.assertEqual(list(self.source.iterdump()), before)

    def test_whole_catalog_removal_pauses_and_preserves_gap_plan(self):
        self.populate(1)
        self.refresh()
        self.source.execute('DELETE FROM market_assets')
        self.refresh(self.now+1)
        self.assertEqual(len(self.policy.snapshot(self.now)['slots']), 1)
        self.assertEqual(self.policy.active(self.now+10000), {})
        self.assertEqual(self.policy.snapshot(self.now)['banned'], [])

    def test_currency_and_minimum_payout_and_sample_filters(self):
        valid = ('BHDOMR', 'USDJPY_otc', 'EURUSD', 'KWDUSD')
        invalid = ('AMAZON', 'XAUUSD', 'BTCUSD', 'ETHUSD_otc', 'EUR/USD', 'USDUSD', 'EURUSD.bad')
        for asset in valid + invalid:
            self.asset(asset)
        self.asset('GBPUSD', n=29, wins=29)
        self.asset('AUDUSD', payout=89.999)
        ranked = rank_candidates(self.source, self.now)
        self.assertEqual({row['asset'] for row in ranked}, set(valid))
        self.assertTrue(all(is_currency_pair(asset) for asset in valid))
        self.assertTrue(all(not is_currency_pair(asset) for asset in invalid))

    def test_default_minimum_excludes_below_92_and_allows_92_and_93(self):
        self.asset('EURUSD', payout=90)
        self.asset('GBPUSD', payout=91.999)
        self.asset('USDJPY', payout=92)
        self.asset('AUDUSD', payout=93)
        self.assertEqual({row['asset'] for row in rank_candidates(self.source, self.now)},
                         {'USDJPY', 'AUDUSD'})
        notices = self.refresh()
        self.assertEqual({notice.payload['asset'] for notice in notices}, {'USDJPY', 'AUDUSD'})
        self.assertEqual(self.policy.snapshot(self.now)['shortfall'], 1)

    def legacy_low_payout_plan(self, *, acknowledged):
        self.policy = SelectionPolicy(self.state, min_payout=90, grace_seconds=0)
        for asset, wins, payout in (('EURUSD', 30, 90), ('GBPUSD', 29, 92),
                                    ('USDJPY', 28, 93), ('AUDUSD', 27, 94)):
            self.asset(asset, wins=wins, payout=payout)
        notices = self.refresh()
        if acknowledged:
            for notice in notices:
                self.policy.confirm_notice(notice.id, self.now)
        old_slots = self.policy.snapshot(self.now)['slots']
        low_notice = next(notice for notice in notices if notice.payload['asset'] == 'EURUSD')
        # This is an increase from the old selected baseline, not a payout dip.
        self.change('EURUSD', 91)
        self.policy = SelectionPolicy(self.state, grace_seconds=0)
        return old_slots, low_notice

    def test_upgrade_stops_persisted_active_91_even_after_increase_from_90(self):
        old_slots, low_notice = self.legacy_low_payout_plan(acknowledged=True)
        activation = max(slot['activation_at'] for slot in old_slots.values())
        self.assertNotIn('EURUSD', self.policy.active(activation))
        notices = self.refresh(activation)
        stopped = next(notice for notice in notices if notice.kind == 'stopped')
        self.assertEqual(stopped.payload['asset'], 'EURUSD')
        self.assertEqual(stopped.payload['reason'], 'payout_below_minimum')
        self.assertIn('92%', stopped.text)
        self.assertIn('EURUSD', self.policy.snapshot(activation)['banned'])
        self.assertFalse(self.policy.confirm_notice(low_notice.id, activation))
        active = self.policy.active(activation)
        self.assertEqual(set(active), {'GBPUSD', 'USDJPY'})
        for slot in active.values():
            old = next(item for item in old_slots.values() if item['asset'] == slot['asset'])
            self.assertEqual(slot['notice_id'], old['notice_id'])
            self.assertEqual(slot['activation_at'], old['activation_at'])
        replacement = next(notice for notice in notices if notice.kind == 'planned')
        self.assertEqual(replacement.payload['asset'], 'AUDUSD')
        self.assertNotIn('AUDUSD', self.policy.active(activation+10000))
        restarted = SelectionPolicy(self.state, grace_seconds=0)
        self.assertIn('EURUSD', restarted.snapshot(activation)['banned'])

    def test_upgrade_cancels_persisted_below_minimum_queued_warning_before_ack(self):
        _, low_notice = self.legacy_low_payout_plan(acknowledged=False)
        notices = self.refresh(self.now+1)
        self.assertTrue(any(notice.kind == 'stopped' and notice.payload['reason'] == 'payout_below_minimum'
                            for notice in notices))
        self.assertFalse(self.policy.confirm_notice(low_notice.id, self.now+2))
        self.assertNotIn('EURUSD', {slot['asset'] for slot in self.policy.snapshot(self.now)['slots'].values()})
        self.assertEqual(self.policy.active(self.now+10000), {})

    def test_upgrade_stops_legacy_below_minimum_plan_even_while_catalog_is_empty(self):
        _, low_notice = self.legacy_low_payout_plan(acknowledged=True)
        # Remove the new event too: the stored old payout alone violates 92%.
        self.source.execute('DELETE FROM asset_payout_events')
        self.source.execute('DELETE FROM market_assets')
        notices = self.refresh(self.now+1)
        self.assertTrue(any(notice.kind == 'stopped' and notice.payload['reason'] == 'payout_below_minimum'
                            for notice in notices))
        self.assertFalse(self.policy.confirm_notice(low_notice.id, self.now+2))
        self.assertIn('EURUSD', self.policy.snapshot(self.now)['banned'])
        self.assertEqual(len(self.policy.snapshot(self.now)['slots']), 2)

    def test_selection_bounds_due_index_without_losing_window_boundary(self):
        self.source.execute('CREATE INDEX prediction_due ON predictions(status,due)')
        self.asset('EURUSD', wins=29, n=29)
        self.prediction('EURUSD', created=self.now-7200, due=self.now-7140-.0000005)
        self.prediction('EURUSD', created=self.now-7201, outcome='LOSS')
        self.source.executemany("INSERT INTO predictions(asset,model,created,due,status,outcome) "
                                "VALUES ('EURUSD',?, ?, ?, 'CLOSED','LOSS')",
                                [(MODEL,-10000-i,-9940-i) for i in range(12000)])
        # A full scan of all closed rows has no place in a two-hour poll.
        work=[0]
        def progress():
            work[0]+=1
            return int(work[0]>100)
        self.source.set_progress_handler(progress,100)
        rows=rank_candidates(self.source,self.now)
        self.source.set_progress_handler(None,0)
        self.assertEqual([(r['wins'],r['n']) for r in rows],[(30,30)])
        self.assertLessEqual(work[0],100)

    def test_only_closed_due_model_window_and_sixty_seconds_count(self):
        self.asset('EURUSD', wins=29, n=29)
        cases = [dict(created=self.now+1), dict(created=self.now-1, due=self.now+59),
                 dict(created=self.now-7201), dict(model='other'), dict(status='PENDING'),
                 dict(status='VOID'), dict(created=self.now-100, due=self.now-100),
                 dict(created=self.now-100, due=self.now-1)]
        for case in cases:
            self.prediction('EURUSD', **case)
        self.assertEqual(rank_candidates(self.source, self.now), [])
        self.prediction('EURUSD')
        ranked = rank_candidates(self.source, self.now)
        self.assertEqual(ranked[0]['n'], 30)

    def test_latest_120_and_ties_have_an_explicit_win_loss_denominator(self):
        self.asset('EURUSD', wins=0, n=130)
        self.source.execute("UPDATE predictions SET outcome='WIN' WHERE id>10")
        # The newest ten IDs are older by construction; latest120 keep IDs1..120.
        row = rank_candidates(self.source, self.now)[0]
        self.assertEqual((row['wins'], row['n']), (110, 120))
        self.prediction('EURUSD', 'TIE', created=self.now-60)
        row = rank_candidates(self.source, self.now)[0]
        self.assertEqual((row['wins'], row['n'], row['ties']), (109, 119, 1))
        self.assertEqual(row['hit_rate'], 109/119)

    def test_payout_weighted_conservative_score_and_deterministic_ties(self):
        self.asset('USDJPY', wins=28, payout=95)
        self.asset('GBPUSD', wins=28, payout=95)
        self.asset('EURUSD', wins=28, payout=99)
        ranked = rank_candidates(self.source, self.now)
        self.assertEqual([row['asset'] for row in ranked], ['EURUSD', 'GBPUSD', 'USDJPY'])
        self.assertTrue(all(row['score_adj'] > 0 for row in ranked))
        lower = wilson_lower(28, 30)
        self.assertAlmostEqual(ranked[0]['score'], lower*1.99-1)
        self.assertNotIn('probability', ranked[0])
        # A deterministic ranking of losing candidates must not fill the slots.
        self.source.execute("UPDATE predictions SET outcome=CASE WHEN id%30 BETWEEN 1 AND 15 THEN 'WIN' ELSE 'LOSS' END")
        rejected = []
        self.assertEqual(rank_candidates(self.source, self.now, diagnostics=rejected), [])
        self.assertEqual(len(rejected), 3)
        self.assertTrue(all(row['score'] < 0 and not row['admission_eligible'] for row in rejected))
        self.assertAlmostEqual(wilson_lower(15, 30), 0.3315412564)

    def test_multiple_testing_fields_do_not_change_the_ranking(self):
        for asset in ('EURUSD', 'GBPUSD', 'USDJPY'):
            self.asset(asset, wins=24, payout=92)
        ranked = rank_candidates(self.source, self.now)
        self.assertEqual({row['candidates_tested'] for row in ranked}, {3})
        for row in ranked:
            self.assertLess(row['wilson_lower_adj'], row['wilson_lower'])
            self.assertIs(row['clears_break_even_adj'],
                          row['wilson_lower_adj'] > 1 / 1.92)
        self.assertEqual([row['asset'] for row in ranked], ['EURUSD', 'GBPUSD', 'USDJPY'])

    def test_live_quote_admission_excludes_stale_history_future_and_previous_session(self):
        self.source.execute('CREATE TABLE quotes(asset TEXT,ts REAL,received REAL,kind TEXT,PRIMARY KEY(asset,ts))')
        self.populate(6)
        rows = [('EURUSD', self.now, self.now, 'stream'),
                ('GBPUSD', self.now-11, self.now, 'stream'),
                ('USDJPY', self.now, self.now, 'history'),
                ('AUDUSD', self.now+1, self.now, 'stream'),
                ('USDCAD', self.now, self.now-11, 'stream'),
                ('NZDUSD', self.now, self.now, 'stream')]
        self.source.executemany('INSERT INTO quotes VALUES (?,?,?,?)', rows)
        self.source.execute("UPDATE market_assets SET connection_epoch=? WHERE asset='NZDUSD'", (self.now+0.5,))
        self.assertEqual([row['asset'] for row in rank_candidates(self.source, self.now)], ['EURUSD'])


class FinishingSelectionTests(unittest.TestCase):
    asset = SelectionTests.asset
    prediction = SelectionTests.prediction
    populate = SelectionTests.populate
    refresh = SelectionTests.refresh
    start = SelectionTests.start
    change = SelectionTests.change

    def setUp(self):
        SelectionTests.setUp(self)
        self.policy = SelectionPolicy(self.state, grace_seconds=300)  # Explicit legacy timed mode.

    def finishing(self, *, count=4, payout=91, offset=0):
        self.populate(count)
        self.now = self.start()+offset
        self.change('EURUSD', payout)
        notices = self.refresh()
        finish = next(notice for notice in notices if notice.kind == 'finishing')
        replacement = next((notice for notice in notices if notice.kind == 'planned'), None)
        return finish, replacement

    def test_default_grace_keeps_subminimum_series_until_exact_boundary_and_survives_restart(self):
        finish, replacement = self.finishing()
        until = self.now+300
        self.assertEqual(finish.payload['finish_until'], until)
        active = self.policy.active(self.now)
        self.assertEqual(set(active), {'EURUSD', 'GBPUSD', 'USDJPY'})
        self.assertEqual(active['EURUSD']['phase'], 'finishing')
        self.assertEqual(active['EURUSD']['current_payout'], 91)
        self.assertTrue(self.policy.signal_allowed('EURUSD', until-0.001))
        self.assertFalse(self.policy.signal_allowed('EURUSD', until))
        self.assertNotIn('AUDUSD', active)
        self.assertEqual(replacement.payload['replacement_for'], 'EURUSD')
        self.policy = SelectionPolicy(self.state, grace_seconds=300)
        self.assertEqual(self.policy.active(until-0.001)['EURUSD']['finish_until'], until)
        self.assertNotIn('EURUSD', self.policy.active(until))
        notices = self.refresh(until)
        closed = next(notice for notice in notices if notice.kind == 'closed')
        self.assertEqual((closed.payload['asset'], closed.payload['reason']), ('EURUSD', 'grace_complete'))
        self.assertIn('EURUSD', self.policy.snapshot(until)['banned'])
        self.assertEqual(set(self.policy.active(until+1000)), {'GBPUSD', 'USDJPY'})
        self.assertFalse(self.policy.confirm_notice(finish.id, until+1))

    def test_repeated_dips_and_recovery_never_extend_or_cancel_deadline(self):
        finish, _ = self.finishing()
        for seconds, payout in ((20, 80), (40, 95), (60, 99), (80, 94), (120, 100)):
            self.change('EURUSD', payout)
            self.refresh(self.now+seconds)
            slot = self.policy.active(self.now+seconds)['EURUSD']
            self.assertEqual(slot['finish_until'], finish.payload['finish_until'])
            self.assertEqual(slot['finish_started'], self.now)
        self.assertEqual(len([notice for notice in self.policy.pending_notices() if notice.kind == 'finishing']), 1)
        self.refresh(self.now+300)
        self.assertNotIn('EURUSD', self.policy.active(self.now+300))
        self.assertIn('EURUSD', self.policy.snapshot(self.now)['banned'])

    def test_dip_then_recovery_between_polls_is_still_one_finishing_transition(self):
        self.populate()
        self.now = self.start()
        self.change('EURUSD', 90)
        self.change('EURUSD', 95)
        notices = self.refresh()
        self.assertEqual(len([notice for notice in notices if notice.kind == 'finishing']), 1)
        slot = self.policy.active(self.now)['EURUSD']
        self.assertEqual((slot['phase'], slot['current_payout'], slot['highwater_payout']), ('finishing', 95, 95))
        self.assertEqual(slot['event_cursor'], self.source.execute('SELECT MAX(rowid) FROM asset_payout_events').fetchone()[0])
        changes = self.state.total_changes
        self.refresh(self.now+1)
        self.assertEqual(self.state.total_changes, changes)

    def test_replacement_waits_for_both_close_and_actual_ack_plus_300_without_fourth_active(self):
        finish, replacement = self.finishing(offset=1)
        until = finish.payload['finish_until']
        self.policy.confirm_notice(replacement.id, self.now+20)
        ready_at = math.ceil((self.now+20+300)/60)*60
        self.assertEqual(len(self.policy.active(until-0.01)), 3)
        self.assertNotIn('AUDUSD', self.policy.active(until-0.01))
        self.refresh(until)
        self.assertEqual(set(self.policy.active(until)), {'GBPUSD', 'USDJPY'})
        self.assertEqual(self.policy.snapshot(until)['replacements'], {})
        self.assertEqual(self.policy.snapshot(until)['slots']['1']['notice_id'], replacement.id)
        self.assertNotIn('AUDUSD', self.policy.active(ready_at-0.01))
        self.assertEqual(set(self.policy.active(ready_at)), {'GBPUSD', 'USDJPY', 'AUDUSD'})
        self.assertEqual(self.policy.active(ready_at)['AUDUSD']['activation_at'], ready_at)

    def test_unconfirmed_replacement_never_activates_after_old_series_closes(self):
        finish, replacement = self.finishing()
        self.refresh(finish.payload['finish_until'])
        self.assertEqual(set(self.policy.active(self.now+100000)), {'GBPUSD', 'USDJPY'})
        self.assertEqual(self.policy.snapshot(self.now)['slots']['1']['notice_id'], replacement.id)
        self.policy.confirm_notice(replacement.id, self.now+1000)
        activation = math.ceil((self.now+1300)/60)*60
        self.assertNotIn('AUDUSD', self.policy.active(activation-0.001))
        self.assertIn('AUDUSD', self.policy.active(activation))

    def test_initial_queued_decline_cancels_immediately_without_finishing(self):
        self.populate()
        notices = self.refresh()
        old = next(notice for notice in notices if notice.payload['asset'] == 'EURUSD')
        self.policy.confirm_notice(old.id, self.now)
        self.change('EURUSD', 91)
        notices = self.refresh(self.now+299)
        self.assertFalse(any(notice.kind == 'finishing' for notice in notices))
        self.assertFalse(self.policy.confirm_notice(old.id, self.now+300))
        self.assertIn('EURUSD', self.policy.snapshot(self.now)['banned'])
        self.assertNotIn('EURUSD', self.policy.active(self.now+100000))

    def test_queued_replacement_decline_cancels_before_promotion_even_after_ack_timer_elapsed(self):
        finish, replacement = self.finishing(count=5)
        self.policy.confirm_notice(replacement.id, self.now)
        self.change('AUDUSD', 94)
        late = finish.payload['finish_until']+100
        notices = self.refresh(late)
        self.assertFalse(self.policy.confirm_notice(replacement.id, late))
        self.assertIn('AUDUSD', self.policy.snapshot(late)['banned'])
        self.assertFalse(any(notice.kind == 'finishing' and notice.payload['asset'] == 'AUDUSD' for notice in notices))
        self.assertEqual(set(self.policy.active(late)), {'GBPUSD', 'USDJPY'})
        self.assertEqual(self.policy.snapshot(late)['slots']['1']['asset'], 'USDCAD')

    def test_unavailable_and_unknown_finishing_series_pause_without_extending_and_resume_below_92(self):
        finish, _ = self.finishing()
        until = finish.payload['finish_until']
        self.change('EURUSD', 91, available=0)
        self.refresh(self.now+1)
        self.assertNotIn('EURUSD', self.policy.active(self.now+1))
        self.assertNotIn('EURUSD', self.policy.snapshot(self.now)['banned'])
        self.change('EURUSD', None)
        self.refresh(self.now+2)
        self.assertNotIn('EURUSD', self.policy.active(self.now+2))
        self.change('EURUSD', 89)
        self.refresh(self.now+3)
        self.assertEqual(self.policy.active(self.now+3)['EURUSD']['current_payout'], 89)
        self.assertEqual(self.policy.active(self.now+3)['EURUSD']['finish_until'], until)
        self.assertEqual(len([notice for notice in self.policy.pending_notices() if notice.kind == 'finishing']), 1)

    def test_simultaneous_drop_and_unavailability_starts_paused_grace(self):
        self.populate()
        self.now = self.start()
        self.change('EURUSD', 91, available=0)
        notices = self.refresh()
        finish = next(notice for notice in notices if notice.kind == 'finishing')
        self.assertNotIn('EURUSD', self.policy.active(self.now))
        self.assertEqual(self.policy.snapshot(self.now)['slots']['1']['finish_until'], self.now+300)
        self.change('EURUSD', 91)
        self.refresh(self.now+1)
        self.assertEqual(self.policy.active(self.now+1)['EURUSD']['finish_until'], finish.payload['finish_until'])

    def test_reconnect_pauses_finishing_until_fresh_session_quotes_and_preserves_deadline(self):
        self.source.execute('CREATE TABLE quotes(asset TEXT,ts REAL,received REAL,kind TEXT,PRIMARY KEY(asset,ts))')
        self.source.executemany('INSERT INTO quotes VALUES (?,?,?,?)',
                                [(asset, self.now, self.now, 'stream') for asset in PAIRS[:4]])
        finish, _ = self.finishing()
        self.source.execute('DELETE FROM market_assets')
        self.refresh(self.now+1)
        self.assertEqual(self.policy.active(self.now+1), {})
        for asset in PAIRS[:4]:
            self.source.execute('INSERT INTO market_assets VALUES (?,?,1,1,?,?)',
                                (asset, 91 if asset == 'EURUSD' else 95, self.now+2, self.now+2))
        self.refresh(self.now+2)
        self.assertEqual(self.policy.active(self.now+2), {})
        self.source.executemany('INSERT INTO quotes VALUES (?,?,?,?)',
                                [(asset, self.now+3, self.now+3, 'stream') for asset in PAIRS[:4]])
        self.refresh(self.now+3)
        self.assertEqual(self.policy.active(self.now+3)['EURUSD']['finish_until'], finish.payload['finish_until'])
        self.assertEqual(len(self.policy.active(self.now+3)), 3)

    def test_restart_after_missed_deadline_closes_before_any_send_even_with_empty_catalog(self):
        finish, replacement = self.finishing()
        self.policy.confirm_notice(replacement.id, self.now)
        self.policy = SelectionPolicy(self.state, grace_seconds=300)
        late = finish.payload['finish_until']+600
        self.assertNotIn('EURUSD', self.policy.active(late))
        self.source.execute('DELETE FROM market_assets')
        notices = self.refresh(late)
        self.assertEqual(self.policy.active(late), {})
        self.assertIn('EURUSD', self.policy.snapshot(late)['banned'])
        self.assertTrue(any(notice.kind == 'closed' and notice.payload['asset'] == 'EURUSD' for notice in notices))
        self.assertEqual(self.policy.snapshot(late)['slots']['1']['notice_id'], replacement.id)
        self.assertFalse(self.policy.confirm_notice(finish.id, late))

    def test_source_change_closes_old_and_queued_and_requires_new_warnings(self):
        finish, replacement = self.finishing()
        notices = self.refresh(self.now+1, key='new-source')
        self.assertFalse(self.policy.confirm_notice(finish.id, self.now+2))
        self.assertFalse(self.policy.confirm_notice(replacement.id, self.now+2))
        self.assertEqual(self.policy.snapshot(self.now)['replacements'], {})
        self.assertEqual(self.policy.active(self.now+100000), {})
        closed_assets = {notice.payload['asset'] for notice in notices if notice.kind == 'closed'}
        self.assertEqual(closed_assets, {'EURUSD', 'GBPUSD', 'USDJPY', 'AUDUSD'})
        self.assertTrue(all(notice.payload['reason'] == 'source_changed' for notice in notices if notice.kind == 'closed'))


class CompletionCountTests(unittest.TestCase):
    asset = SelectionTests.asset
    prediction = SelectionTests.prediction
    populate = SelectionTests.populate
    refresh = SelectionTests.refresh
    change = SelectionTests.change

    def setUp(self):
        SelectionTests.setUp(self)
        self.policy = SelectionPolicy(self.state)

    def start(self):
        notices = self.refresh()
        for notice in notices:
            self.policy.confirm_notice(notice.id, self.now)
        return self.now

    def finishing(self):
        self.populate(5)
        self.start()
        self.now += 1
        self.change('EURUSD', 91)
        notices = self.refresh()
        finish = next(notice for notice in notices if notice.kind == 'finishing')
        replacement = next(notice for notice in notices if notice.kind == 'planned')
        return finish.payload['series_id'], replacement

    def test_default_initial_and_replacement_ack_activate_immediately_with_separate_finisher(self):
        series, replacement = self.finishing()
        self.assertEqual(len(self.policy.snapshot(self.now)['slots']), 3)
        self.assertEqual(self.policy.snapshot(self.now)['slots']['1']['asset'], 'AUDUSD')
        self.assertEqual(set(self.policy.snapshot(self.now)['finishing']), {series})
        self.assertNotIn('AUDUSD', self.policy.active(self.now))
        self.policy.confirm_notice(replacement.id, self.now+3.5)
        self.assertNotIn('AUDUSD', self.policy.active(self.now+3.49))
        self.assertEqual(len(self.policy.active(self.now+3.5)), 4)
        finish = self.policy.active(self.now+3.5)['EURUSD']
        self.assertEqual((finish['completion_limit'], finish['completion_issued'], finish['completion_confirmed']), (5, 0, 0))
        self.assertIsNone(finish['finish_until'])
        self.assertEqual(finish['completion_remaining'], 5)

    def test_exactly_five_reservations_close_only_after_fifth_outcome_and_authorize_own_fifth(self):
        series, _ = self.finishing()
        for index in range(5):
            attempt = f'attempt-{index}'
            self.assertTrue(self.policy.reserve_completion('EURUSD', series, attempt, self.now+index*60))
            self.assertTrue(self.policy.signal_allowed('EURUSD', self.now, attempt_id=attempt))
            if index == 4:
                self.assertNotIn('EURUSD', self.policy.active(self.now))
                self.assertFalse(self.policy.reserve_completion('EURUSD', series, 'sixth', self.now))
                self.assertFalse(any(notice.kind == 'closed' for notice in self.policy.pending_notices()))
            self.assertTrue(self.policy.confirm_completion(attempt, self.now+index*60+1))
        self.assertNotIn(series, self.policy.snapshot(self.now)['finishing'])
        self.assertIn('EURUSD', self.policy.snapshot(self.now)['banned'])
        closed = [notice for notice in self.policy.pending_notices() if notice.kind == 'closed']
        self.assertEqual(len(closed), 1)
        self.assertEqual((closed[0].payload['completion_issued'], closed[0].payload['completion_confirmed']), (5, 5))
        self.assertFalse(self.policy.signal_allowed('EURUSD', self.now, attempt_id='attempt-4'))

    def test_fifth_rejected_refunds_only_once_and_ambiguous_fifth_consumes(self):
        series, _ = self.finishing()
        for index in range(4):
            self.policy.reserve_completion('EURUSD', series, str(index), self.now)
            self.policy.confirm_completion(str(index), self.now)
        self.assertTrue(self.policy.reserve_completion('EURUSD', series, 'rejected', self.now))
        self.assertTrue(self.policy.reject_completion('rejected', self.now))
        self.assertTrue(self.policy.reject_completion('rejected', self.now))
        self.assertFalse(self.policy.confirm_completion('rejected', self.now))
        slot = self.policy.active(self.now)['EURUSD']
        self.assertEqual((slot['completion_issued'], slot['completion_reserved']), (4, 0))
        self.assertTrue(self.policy.reserve_completion('EURUSD', series, 'ambiguous', self.now))
        self.assertTrue(self.policy.settle_completion('ambiguous', 'unknown', self.now))
        self.assertTrue(self.policy.settle_completion('ambiguous', 'unknown', self.now))
        self.assertFalse(self.policy.confirm_completion('ambiguous', self.now))
        self.assertNotIn(series, self.policy.snapshot(self.now)['finishing'])
        self.assertEqual(len([notice for notice in self.policy.pending_notices() if notice.kind == 'closed']), 1)

    def test_restart_recovers_reserved_fifth_as_unknown_and_closes_once(self):
        series, _ = self.finishing()
        for index in range(4):
            self.policy.reserve_completion('EURUSD', series, str(index), self.now)
            self.policy.confirm_completion(str(index), self.now)
        self.policy.reserve_completion('EURUSD', series, 'crashed-fifth', self.now)
        self.policy = SelectionPolicy(self.state)
        self.assertNotIn(series, self.policy.snapshot(self.now)['finishing'])
        self.assertEqual(self.state.execute("SELECT status FROM selection_completion_attempts WHERE attempt_id='crashed-fifth'").fetchone(), ('UNKNOWN',))
        closed = [notice for notice in self.policy.pending_notices() if notice.kind == 'closed']
        self.assertEqual((closed[0].payload['completion_issued'], closed[0].payload['completion_confirmed']), (5, 4))
        self.policy = SelectionPolicy(self.state)
        self.assertEqual(len([notice for notice in self.policy.pending_notices() if notice.kind == 'closed']), 1)
        self.assertFalse(self.policy.reject_completion('crashed-fifth', self.now))

    def test_partial_reserved_restart_preserves_consumed_budget_without_time_expiry(self):
        series, _ = self.finishing()
        for index in range(3):
            self.assertTrue(self.policy.reserve_completion('EURUSD', series, str(index), self.now))
        self.policy = SelectionPolicy(self.state)
        slot = self.policy.active(self.now+86400)['EURUSD']
        self.assertEqual((slot['completion_issued'], slot['completion_reserved'], slot['completion_remaining']), (3, 0, 2))
        self.change('EURUSD', 80, available=0)
        self.refresh(self.now+86400)
        self.assertNotIn('EURUSD', self.policy.active(self.now+86400))
        self.change('EURUSD', 99)
        self.refresh(self.now+86401)
        self.assertEqual(self.policy.active(self.now+86401)['EURUSD']['completion_issued'], 3)

    def test_repeated_drop_and_recovery_preserve_same_series_and_do_not_duplicate_normal_assets(self):
        series, replacement = self.finishing()
        self.policy.confirm_notice(replacement.id, self.now)
        self.policy.reserve_completion('EURUSD', series, 'once', self.now)
        self.policy.confirm_completion('once', self.now)
        for payout in (80, 95, 99, 93):
            self.change('EURUSD', payout)
            self.refresh(self.now+10)
        slot = self.policy.active(self.now+10)['EURUSD']
        self.assertEqual((slot['series_id'], slot['completion_issued']), (series, 1))
        self.assertEqual(len(self.policy.snapshot(self.now)['slots']), 3)
        all_assets = [record['asset'] for name in ('slots', 'finishing') for record in self.policy.snapshot(self.now)[name].values()]
        self.assertEqual(len(all_assets), len(set(all_assets)))
        self.assertEqual(len([notice for notice in self.policy.pending_notices() if notice.kind == 'finishing']), 1)

    def test_migrate_timed_finisher_and_warned_replacement_preserving_notice_ack(self):
        self.policy = SelectionPolicy(self.state, grace_seconds=300)
        self.populate(4)
        for notice in self.refresh():
            self.policy.confirm_notice(notice.id, self.now)
        self.now = math.ceil((self.now+300)/60)*60
        self.change('EURUSD', 91)
        notices = self.refresh()
        replacement = next(notice for notice in notices if notice.kind == 'planned')
        self.policy.confirm_notice(replacement.id, self.now)
        self.policy = SelectionPolicy(self.state)
        self.refresh(self.now+1)
        normal = self.policy.snapshot(self.now)['slots']['1']
        self.assertEqual((normal['notice_id'], normal['activation_at']), (replacement.id, self.now))
        self.assertEqual(self.policy.snapshot(self.now)['replacements'], {})
        self.assertEqual(self.policy.active(self.now+1000)['EURUSD']['completion_remaining'], 5)
        self.assertIn('AUDUSD', self.policy.active(self.now+1))

    def test_source_change_then_late_completion_cannot_revive_or_count_new_series(self):
        series, _ = self.finishing()
        self.policy.reserve_completion('EURUSD', series, 'in-flight', self.now)
        self.refresh(self.now+1, key='different-source')
        self.assertEqual(self.policy.snapshot(self.now)['finishing'], {})
        self.assertFalse(self.policy.reserve_completion('EURUSD', series, 'in-flight', self.now+1))
        self.assertTrue(self.policy.confirm_completion('in-flight', self.now+2))
        self.assertEqual(self.policy.snapshot(self.now)['finishing'], {})
        self.assertFalse(self.policy.reserve_completion('EURUSD', series, 'late', self.now+2))


class PlanDirectionTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.execute('CREATE TABLE bars(asset TEXT,minute INTEGER,c REAL,PRIMARY KEY(asset,minute))')
        self.now = 10001
        self.minute = int(self.now//60)*60

    def bars(self, closes):
        self.db.executemany('INSERT OR REPLACE INTO bars VALUES (?,?,?)',
                            [('EURUSD', self.minute-60-index*60, close) for index, close in enumerate(closes)])

    def test_estimate_uses_only_ten_consecutive_closed_bars(self):
        self.bars([2]*3+[1]*7)
        self.db.execute('INSERT INTO bars VALUES (?,?,?)', ('EURUSD', self.minute, 0.00001))
        self.assertEqual(plan_direction(self.db, 'EURUSD', self.now), dict(direction='call', direction_at=self.now))
        self.bars([1]*3+[2]*7)
        self.assertEqual(plan_direction(self.db, 'EURUSD', self.now)['direction'], 'put')

    def test_tie_gap_invalid_or_missing_schema_returns_unknown(self):
        self.bars([1]*10)
        self.assertIsNone(plan_direction(self.db, 'EURUSD', self.now)['direction'])
        self.bars([2]*3+[1]*7)
        self.db.execute('DELETE FROM bars WHERE minute=?', (self.minute-120,))
        self.assertIsNone(plan_direction(self.db, 'EURUSD', self.now)['direction'])
        for invalid in (None, 0, float('inf')):
            self.bars([invalid]+[1]*9)
            self.assertIsNone(plan_direction(self.db, 'EURUSD', self.now)['direction'])
        self.db.execute('DROP TABLE bars')
        self.assertEqual(plan_direction(self.db, 'EURUSD', self.now), dict(direction=None, direction_at=self.now))


if __name__ == '__main__':
    unittest.main()
