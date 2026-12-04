"""Synthetic calendar/source snapshots; no network or trading operations."""
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from signaldesk.news_analytics import build_report, render_report


class Calendar:
    def __init__(self, events=None, status='ok'):
        self.rows = events if events is not None else [event()]
        self.status = status

    def events(self, *, as_of, start, end):
        return list(self.rows)

    def health(self, *, as_of):
        return {'status':self.status,'last_success':900,'age_seconds':as_of-900}


def event(**overrides):
    value = dict(event_key='event-1',currency='USD',title='GDP',impact='HIGH',
                 scheduled_ts=1000,first_seen_ts=900,last_seen_ts=900,
                 forecast='2.1%',previous='2.0%',actual=None,
                 source_url='https://www.forexfactory.com/calendar',source='forex_factory')
    value.update(overrides)
    return value


class NewsAnalyticsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root/'analysis.sqlite3'
        self.writer = sqlite3.connect(self.path)
        self.addCleanup(self.writer.close)
        self.writer.executescript('''
            CREATE TABLE quotes(asset TEXT,ts REAL,price REAL,kind TEXT,received REAL,
                                PRIMARY KEY(asset,ts));
            CREATE TABLE predictions(id INTEGER PRIMARY KEY,asset TEXT,created REAL,
                                     due REAL,status TEXT,outcome TEXT);
            CREATE TABLE secret_account_settings(key TEXT,value TEXT);
            INSERT INTO secret_account_settings VALUES ('auth','PRIVATE_AUTH_VALUE');
        ''')

    def quote(self, timestamp, price=1.0, *, asset='EURUSD', received=None, kind='stream'):
        self.writer.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',
                            (asset,timestamp,price,kind,timestamp if received is None else received))

    def prediction(self, created, outcome='WIN', *, asset='EURUSD', status='CLOSED', due=None):
        self.writer.execute('INSERT INTO predictions(asset,created,due,status,outcome) VALUES (?,?,?,?,?)',
                            (asset,created,created+60 if due is None else due,status,outcome))

    def report(self, events=None, now=2000, status='ok'):
        self.writer.commit()
        return build_report(self.path,Calendar(events,status),now=now)

    def reaction(self, report, index=0, asset='EURUSD'):
        return next(row for row in report['events'][index]['reactions'] if row['asset']==asset)

    def test_observed_stream_reactions_at_one_five_and_fifteen_minutes(self):
        for ts,price in ((1001,100),(1062,102),(1304,98),(1901,105)):
            self.quote(ts,price)
        row = self.reaction(self.report())
        self.assertEqual(row['baseline']['ts'],1001)
        for minute,change in (('1',2),('5',-2),('15',5)):
            self.assertEqual(row['horizons'][minute]['status'],'observed')
            self.assertAlmostEqual(row['horizons'][minute]['change'],change)
            self.assertAlmostEqual(row['horizons'][minute]['change_percent'],change)

    def test_baseline_never_uses_history_or_pre_event_or_late_price(self):
        self.quote(999,1)
        self.quote(1000,50,kind='history')
        self.quote(1011,100)
        self.quote(1060,200)
        row = self.reaction(self.report())
        self.assertIsNone(row['baseline'])
        self.assertEqual(row['horizons']['1']['status'],'no_baseline')
        self.assertIsNone(row['horizons']['1']['change'])

    def test_asof_excludes_future_receipts_and_bad_or_delayed_clock_rows(self):
        self.quote(1000,100,received=999)  # Received before quote timestamp.
        self.quote(1001,200,received=1012)  # Over ten seconds late.
        self.quote(1002,10,received=1003)
        self.quote(1060,30,received=1200)  # Unknown as of requested snapshot.
        self.quote(1061,12,received=1100)  # Received in time for snapshot but delayed.
        self.quote(1062,13,received=1063)
        row = self.reaction(self.report(now=1070))
        self.assertEqual(row['baseline']['price'],10)
        self.assertEqual(row['horizons']['1']['quote']['price'],13)
        self.assertEqual(row['horizons']['5']['status'],'waiting')
        self.assertIsNone(row['horizons']['5']['change'])

    def test_future_target_quote_does_not_leak_into_report(self):
        self.quote(1000,10)
        self.quote(1065,20)
        row = self.reaction(self.report(now=1062))
        self.assertEqual(row['horizons']['1']['status'],'awaiting_quote')
        self.assertIsNone(row['horizons']['1']['quote'])

    def test_missing_horizon_is_not_zero_return(self):
        self.quote(1000,10)
        self.quote(1071,100)
        row = self.reaction(self.report())
        self.assertEqual(row['horizons']['1']['status'],'missing_quote')
        self.assertIsNone(row['horizons']['1']['change_percent'])
        self.assertIn('нет котировки',render_report(self.report()))

    def test_otc_context_and_currency_matching_exclude_stocks_and_crypto(self):
        for asset in ('EURUSD','GBPUSD_otc','EURJPY','AAPL','BTCUSD'):
            self.quote(1000,10,asset=asset)
            self.quote(1060,11,asset=asset)
        report = self.report()
        row = report['events'][0]
        self.assertEqual(row['matched_assets'],['EURUSD','GBPUSD_otc'])
        otc = self.reaction(report,asset='GBPUSD_otc')
        self.assertEqual(otc['market'],'OTC')
        self.assertEqual(otc['interpretation'],'context_only')
        self.assertEqual(set(report['source_coverage']['assets']),{'EURUSD','EURJPY','GBPUSD_otc'})
        rendered = render_report(report)
        self.assertIn('GBP/USD OTC · контекст',rendered)
        self.assertIn('связь с котировками реального валютного рынка не подтверждена',rendered)

    def test_all_currency_event_matches_all_currency_pairs(self):
        for asset in ('EURUSD','EURJPY','AAPL'):
            self.quote(1000,1,asset=asset)
        row = self.report([event(currency='ALL')])['events'][0]
        self.assertEqual(row['matched_assets'],['EURJPY','EURUSD'])

    def test_prediction_counts_separate_known_and_retrospective_and_void(self):
        self.quote(1000,10)
        self.prediction(850,'WIN')  # Formed before first calendar observation.
        self.prediction(950,'LOSS')
        self.prediction(1000,'TIE')
        self.prediction(1200,'MISSING_QUOTE',status='VOID')
        self.prediction(1950,'WIN',due=2010)  # Outcome beyond report snapshot.
        self.prediction(1100,'WIN',asset='EURJPY')  # Wrong currency.
        self.prediction(500,'WIN')  # Outside event window.
        self.prediction(1300,'WIN',status='PENDING')
        row = self.report()['events'][0]['predictions']
        self.assertEqual(row['observed'],4)
        self.assertEqual(row['known_event_at_prediction'],3)
        self.assertEqual(row['retrospective'],1)
        self.assertEqual(row['outcomes'],{'WIN':1,'LOSS':1,'TIE':1,'VOID':1,'OTHER':0})
        self.assertEqual(row['known_event_outcomes']['WIN'],0)

    def test_late_first_seen_event_is_retrospective_even_for_later_predictions(self):
        self.quote(1000,10)
        self.prediction(1100)
        row = self.report([event(first_seen_ts=1050)])['events'][0]
        self.assertTrue(row['retrospective_only'])
        self.assertFalse(row['seen_before_event'])
        self.assertEqual(row['predictions']['known_event_at_prediction'],0)
        self.assertEqual(row['predictions']['retrospective'],1)
        self.assertIn('только ретроспективный анализ',render_report(self.report([event(first_seen_ts=1050)])))

    def test_overlapping_events_have_per_event_counts_without_combined_total(self):
        self.quote(1000,10)
        self.prediction(1000)
        report = self.report([event(),event(event_key='event-2',scheduled_ts=1001)])
        self.assertEqual([e['predictions']['observed'] for e in report['events']],[1,1])
        self.assertNotIn('total_predictions',report)
        self.assertIn('не суммируются',render_report(report))

    def test_later_schedule_revision_cannot_be_used_by_earlier_predictions(self):
        # Event originally known at 10:00 for 12:00, revised to 13:00 at 13:10.
        # A forecast at 12:55 cannot be labelled as knowing this new schedule.
        self.quote(13*3600,10)
        self.prediction(12*3600+55*60)
        revised = event(first_seen_ts=10*3600,scheduled_ts=13*3600,
                        revision_first_seen_ts=13*3600+10*60)
        report = self.report([revised],now=14*3600)
        row = report['events'][0]
        self.assertEqual(row['known_from_ts'],13*3600+10*60)
        self.assertTrue(row['retrospective_only'])
        self.assertFalse(row['seen_before_event'])
        self.assertEqual(row['predictions']['observed'],1)
        self.assertEqual(row['predictions']['known_event_at_prediction'],0)
        self.assertEqual(row['predictions']['retrospective'],1)
        self.assertIn('более ранним прогнозам эта версия не приписывается',render_report(report))

    def test_future_revision_not_included_in_asof_report(self):
        report = self.report([event(revision_first_seen_ts=2100)],now=2000)
        self.assertEqual(report['events'],[])

    def test_upcoming_calendar_visible_without_source_file_and_no_file_created(self):
        missing = self.root/'missing.sqlite3'
        report = build_report(missing,Calendar([event(scheduled_ts=3000)]),now=2000)
        self.assertFalse(missing.exists())
        self.assertEqual(report['source_coverage']['status'],'unavailable')
        self.assertEqual(report['events'][0]['timing'],'upcoming')
        self.assertEqual(report['events'][0]['reactions'],[])
        self.assertIn('Ближайшие события',render_report(report))

    def test_missing_schema_does_not_initialize_or_mutate_ledger(self):
        path = self.root/'empty.sqlite3'
        with sqlite3.connect(path) as db:
            db.execute('CREATE TABLE unrelated(x)')
        db.close()
        before = path.read_bytes()
        report = build_report(path,Calendar(),now=2000)
        self.assertEqual(report['source_coverage']['status'],'missing_quotes_schema')
        self.assertEqual(path.read_bytes(),before)

    def test_readonly_serializable_bounded_and_no_sensitive_settings(self):
        self.quote(1000,10)
        self.writer.commit()
        before = hashlib.sha256(self.path.read_bytes()).hexdigest()
        stamp = self.path.stat().st_mtime_ns
        report = self.report()
        json.dumps(report,allow_nan=False)
        self.assertEqual(hashlib.sha256(self.path.read_bytes()).hexdigest(),before)
        self.assertEqual(self.path.stat().st_mtime_ns,stamp)
        self.assertNotIn('PRIVATE_AUTH',json.dumps(report))
        self.assertNotIn('secret_account_settings',render_report(report))

    def test_future_observation_and_outside_window_events_filtered(self):
        rows = [event(),event(event_key='future-seen',first_seen_ts=2100),
                event(event_key='outside',scheduled_ts=1000000)]
        report = self.report(rows)
        self.assertEqual([e['event_key'] for e in report['events']],['event-1'])

    def test_calendar_stale_health_and_plain_text_values_preserved(self):
        report = self.report([event(title='GDP | <script>\n[ignore](command)',actual='FAKE')],status='stale')
        self.assertEqual(report['calendar_health']['status'],'stale')
        self.assertIsNone(report['events'][0]['actual'])
        self.assertFalse(report['events'][0]['actual_available'])
        rendered = render_report(report)
        self.assertNotIn('<script>',rendered)
        self.assertIn('\\|',rendered)
        self.assertIn('Факт / отклонение от прогноза: недоступно',rendered)

    def test_invalid_report_time_rejected(self):
        for now in (float('nan'),float('inf'),-1,True,'now'):
            with self.subTest(now=now), self.assertRaises(ValueError):
                self.report(now=now)


if __name__=='__main__':
    unittest.main()
