"""Synthetic ledgers exercise offline reporting without importing the collector."""
from contextlib import closing, redirect_stderr, redirect_stdout
import hashlib
import io
import json
import math
from pathlib import Path
import sqlite3
import tempfile
import unittest

from signaldesk.night_report import build_report, build_stats, main, open_readonly


SCHEMA = '''
CREATE TABLE quotes(asset TEXT,ts REAL,price REAL,kind TEXT,received REAL,raw_ts REAL,
                    PRIMARY KEY(asset,ts));
CREATE TABLE bars(asset TEXT,minute INTEGER,o REAL,h REAL,l REAL,c REAL);
CREATE TABLE predictions(id INTEGER PRIMARY KEY,asset TEXT,model TEXT,created REAL,
    due REAL,entry_ts REAL,entry REAL,direction TEXT,status TEXT,exit REAL,outcome TEXT);
CREATE TABLE demo_orders(request_id INTEGER PRIMARY KEY,asset TEXT,direction TEXT,
    amount REAL,created REAL,horizon INTEGER,status TEXT,broker_id TEXT,entry REAL,
    exit REAL,profit REAL,closed REAL,payout REAL,reason TEXT);
CREATE TABLE events(ts REAL,code TEXT);
'''


class NightReportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)
        self.path = self.folder / 'analysis.sqlite3'
        self.writer = sqlite3.connect(self.path)
        self.addCleanup(self.writer.close)
        self.writer.executescript(SCHEMA)

    def quote(self, minute, second, price, *, asset='EURUSD', kind='stream', lag=1):
        ts = minute + second
        self.writer.execute('INSERT INTO quotes VALUES (?,?,?,?,?,?)',
                            (asset, ts, price, kind, ts + lag, ts))

    def order(self, rid, status='CLOSED', profit=1, *, asset='EURUSD', amount=1):
        self.writer.execute('''INSERT INTO demo_orders
            (request_id,asset,direction,amount,created,horizon,status,broker_id,profit,closed,payout,reason)
            VALUES (?,?,?,?,?,60,?,?,?, ?,92,?)''',
            (rid, asset, 'call', amount, 1200 + rid, status,
             'BROKER_PRIVATE_' + str(rid), profit, 1300 + rid if status == 'CLOSED' else None,
             'SECRET_REASON_USER_ID'))

    def read(self, *, now=2000, status=None):
        self.writer.commit()
        with closing(open_readonly(self.path)) as db:
            return build_stats(db, now=now, status=status)

    def report(self, *, now=2000, status=None):
        self.writer.commit()
        with closing(open_readonly(self.path)) as db:
            return build_report(db, now=now, status=status)

    def test_build_is_readonly_and_does_not_create_staking_schema(self):
        self.order(987654321)
        self.quote(1200, 5, 1.0)
        self.quote(1200, 55, 1.1)
        self.writer.commit()
        before = hashlib.sha256(self.path.read_bytes()).hexdigest()
        modified = self.path.stat().st_mtime_ns
        with closing(open_readonly(self.path)) as db:
            self.assertEqual(db.execute('PRAGMA query_only').fetchone()[0], 1)
            before_schema = db.execute('SELECT name,sql FROM sqlite_master ORDER BY name').fetchall()
            report = build_report(db, now=2000)
            self.assertEqual(db.total_changes, 0)
            self.assertEqual(before_schema, db.execute('SELECT name,sql FROM sqlite_master ORDER BY name').fetchall())
            with self.assertRaises(sqlite3.OperationalError):
                db.execute('INSERT INTO events VALUES (1,?)', ('unsafe',))
            db.execute('PRAGMA query_only=OFF')
            with self.assertRaises(sqlite3.OperationalError):
                db.execute('INSERT INTO events VALUES (1,?)', ('still readonly',))
        self.assertEqual(hashlib.sha256(self.path.read_bytes()).hexdigest(), before)
        self.assertEqual(self.path.stat().st_mtime_ns, modified)
        self.assertNotIn('987654321', report)
        self.assertNotIn('BROKER_PRIVATE', report)
        self.assertNotIn('SECRET_REASON', report)

    def test_stream_only_complete_minutes_exclude_incomplete_late_and_gaps(self):
        self.quote(1200, 5, 100)
        self.quote(1200, 55, 101)
        self.quote(1260, 5, 999)
        self.quote(1260, 55, 900, lag=11)  # Whole minute rejected.
        self.quote(1320, 10, 120, lag=10)  # Inclusive quality boundaries.
        self.quote(1320, 50, 120, lag=10)
        self.quote(1380, 5, 121)
        self.quote(1380, 55, 121)
        self.quote(1440, 11, 800)  # No quote early enough.
        self.quote(1440, 55, 900)
        self.quote(1500, 5, 500)  # No quote late enough.
        self.quote(1500, 49, 600)
        self.quote(1560, 5, 0.01, kind='history')
        self.quote(1560, 55, 10000, kind='history')
        self.quote(1620, 5, 500)  # Minute has not ended at now=1650.
        self.quote(1620, 55, 600)
        self.writer.execute('INSERT INTO bars VALUES (?,?,?,?,?,?)', ('EURUSD', 1200, 0.001, 99999, 0.001, 99999))
        row = self.read(now=1650)['pairs'][0]
        self.assertEqual(row['complete_minutes'], 3)
        self.assertEqual(row['expected_minutes'], 6)
        self.assertEqual(row['coverage_pct'], 50)
        self.assertEqual(row['rejected_minutes'], 3)
        self.assertEqual(row['return_pairs'], 1)
        self.assertEqual(row['gap_count'], 1)
        self.assertEqual(row['missing_minutes_between_complete'], 1)
        self.assertAlmostEqual(row['change_pct'], 21)
        self.assertEqual(row['median_range_pct'], 0)
        self.assertAlmostEqual(row['rms_log_return_pct'], 100 * abs(math.log(121 / 120)))
        report = self.report(now=1650)
        self.assertIn('таблица bars и history не используются', report)
        self.assertIn('без годового пересчёта', report)

    def test_missing_whole_minutes_are_in_coverage_and_never_join_returns(self):
        for minute, price in ((1200, 100), (1380, 200)):
            self.quote(minute, 5, price)
            self.quote(minute, 55, price)
        row = self.read()['pairs'][0]
        self.assertEqual((row['complete_minutes'], row['expected_minutes']), (2, 4))
        self.assertEqual(row['missing_minutes_between_complete'], 2)
        self.assertIsNone(row['rms_log_return_pct'])

    def test_negative_lag_nonpositive_price_and_single_quote_are_rejected(self):
        for minute, values in ((1200, ((5, 1, -1), (55, 1, 1))),
                               (1260, ((5, 0, 1), (55, 1, 1))),
                               (1320, ((5, 1, 1),))):
            for second, price, lag in values:
                self.quote(minute, second, price, lag=lag)
        row = self.read()['pairs'][0]
        self.assertEqual(row['complete_minutes'], 0)
        self.assertIsNone(row['change_pct'])

    def test_unresolved_profit_never_contributes_and_staking_join_is_per_order(self):
        self.writer.execute('CREATE TABLE staking_orders(request_id INTEGER PRIMARY KEY,run_id INTEGER,step INTEGER,applied INTEGER)')
        self.order(1, profit=9.2, amount=10, asset='EURUSD_otc')
        self.order(2, profit=-10, amount=10)
        self.order(3, profit=0)
        self.order(4, profit=None)
        for rid, state in enumerate(('UNKNOWN', 'INTENT', 'OPEN', 'REJECTED'), 5):
            self.order(rid, status=state, profit=10000, amount=30)
        self.writer.execute('INSERT INTO staking_orders VALUES (1,1,0,1)')
        stats = self.read(status={'demo_balance_verified': False, 'demo_balance': 100000})
        summary = stats['order_summary']
        self.assertEqual((summary['closed'], summary['wins'], summary['losses'], summary['ties'], summary['missing_profit']), (4, 1, 1, 1, 1))
        self.assertAlmostEqual(summary['net'], -0.8)
        self.assertIsNone(stats['status']['balance'])
        self.assertEqual(stats['orders'][0]['staking_mode'], 'progressive')
        self.assertEqual(stats['orders'][1]['staking_mode'], 'fixed')
        report = self.report()
        self.assertIn('UNKNOWN: 1; INTENT: 1; OPEN: 1; REJECTED: 1', report)
        self.assertIn('**-0.80**', report)
        self.assertNotIn('+10000', report)
        self.assertIn('не меняет UNKNOWN на REJECTED', report)

    def test_old_schema_without_staking_does_not_guess_mode(self):
        self.order(1, amount=30)
        stats = self.read()
        self.assertFalse(stats['staking_joined'])
        self.assertEqual(stats['orders'][0]['staking_mode'], 'unknown')
        self.assertEqual(stats['staking_profile']['mode'], 'fixed')
        self.assertIsNone(stats['staking_profile']['base_stake'])
        self.assertIn('по сумме ставки он не угадывается', self.report())
        self.assertEqual(self.writer.execute("SELECT COUNT(*) FROM sqlite_master WHERE name='staking_orders'").fetchone()[0], 0)

    def test_active_base_one_profile_is_read_from_database_without_mutation(self):
        self.writer.execute('''CREATE TABLE staking_state(id INTEGER PRIMARY KEY,run_id INTEGER,
            step INTEGER,blocked INTEGER,reason TEXT,base_stake INTEGER)''')
        self.writer.execute('INSERT INTO staking_state VALUES (1,1,1,0,NULL,1)')
        self.writer.commit()
        before = self.path.read_bytes()
        # A stale status must not replace the authoritative saved DB profile.
        stale_status = {'staking': {'steps': [10, 30, 90, 270], 'step': 4, 'base_stake': 10}}
        profile = self.read(status=stale_status)['staking_profile']
        self.assertEqual(profile['steps'], [1, 3, 9, 27])
        self.assertEqual((profile['base_stake'], profile['step'], profile['next_stake']), (1, 2, 3))
        self.assertFalse(profile['legacy_schema'])
        report = self.report(status=stale_status)
        self.assertIn('**1 → 3 → 9 → 27**; шаг **2/4**', report)
        self.assertIn('−40 виртуальных единиц', report)
        self.assertNotIn('−400', report)
        self.assertEqual(self.path.read_bytes(), before)

    def test_existing_legacy_state_without_base_column_keeps_base_ten_readonly(self):
        self.writer.execute('''CREATE TABLE staking_state(id INTEGER PRIMARY KEY,run_id INTEGER,
            step INTEGER,blocked INTEGER,reason TEXT)''')
        self.writer.execute('INSERT INTO staking_state VALUES (1,7,2,0,NULL)')
        self.writer.commit()
        before = self.path.read_bytes()
        profile = self.read()['staking_profile']
        self.assertEqual(profile['steps'], [10, 30, 90, 270])
        self.assertEqual((profile['base_stake'], profile['step'], profile['next_stake']), (10, 3, 90))
        self.assertTrue(profile['legacy_schema'])
        report = self.report()
        self.assertIn('**10 → 30 → 90 → 270**; шаг **3/4**', report)
        self.assertIn('−400 виртуальных единиц', report)
        self.assertIn('читает его без миграции', report)
        self.assertEqual(self.path.read_bytes(), before)
        self.assertNotIn('base_stake', {row[1] for row in self.writer.execute('PRAGMA table_info(staking_state)')})

    def test_predictions_are_separate_and_missing_percent_has_explicit_denominator(self):
        rows = [('EURUSD_otc', 'CLOSED', 'WIN'), ('EURUSD_otc', 'CLOSED', 'LOSS'),
                ('EURUSD_otc', 'CLOSED', 'TIE'), ('EURUSD_otc', 'VOID', 'MISSING_QUOTE'),
                ('EURUSD_otc', 'PENDING', None), ('EURUSD', 'CLOSED', 'TIE')]
        for rid, (asset, state, outcome) in enumerate(rows):
            self.writer.execute('INSERT INTO predictions(id,asset,status,outcome) VALUES (?,?,?,?)',
                                (rid, asset, state, outcome))
        self.order(1, profit=-10)
        stats = self.read()
        self.assertEqual(stats['predictions']['OTC'], {'WIN': 1, 'LOSS': 1, 'TIE': 1, 'VOID': 1, 'PENDING': 1, 'OTHER': 0})
        self.assertEqual(stats['missing_quotes'], {'OTC': 1})
        self.assertEqual(stats['order_summary']['wins'], 0)
        report = self.report()
        self.assertIn('| OTC | 1 | 1 | 1 | 1 | 1 | 0 | 50.00% | 2 | 1/5 (20.00%) |', report)
        self.assertIn('| обычные | 0 | 0 | 1 | 0 | 0 | 0 | н/д | 0 | 0/1 (0.00%) |', report)

    def test_no_quotes_all_ties_no_accuracy_or_volatility_invented(self):
        self.order(1, profit=0)
        self.writer.execute("INSERT INTO predictions(id,asset,status,outcome) VALUES (1,'EURUSD','CLOSED','TIE')")
        stats = self.read()
        self.assertEqual(stats['order_summary']['net'], 0)
        self.assertTrue(all(row['change_pct'] is None and row['rms_log_return_pct'] is None for row in stats['pairs']))
        report = self.report()
        self.assertIn('| обычные | 0 | 0 | 1 | 0 | 0 | 0 | н/д | 0 |', report)

    def test_coverage_separates_history_fresh_stream_and_late_flush(self):
        self.quote(1200, 5, 1, kind='history', lag=600)
        self.quote(1260, 5, 1, asset='EURUSD_otc', lag=2)
        self.quote(1320, 5, 1, asset='EURUSD_otc', lag=3640)
        coverage = {row['kind']: row for row in self.read(now=5000)['coverage']}
        self.assertEqual(coverage['history']['count'], 1)
        self.assertEqual(coverage['stream']['count'], 2)
        self.assertEqual(coverage['stream_fresh']['count'], 1)
        self.assertEqual(coverage['stream_late']['count'], 1)
        self.assertEqual(coverage['stream']['otc_assets'], 1)
        report = self.report(now=5000)
        self.assertIn('Research.add', report)
        self.assertIn('Позднее получение старой цены не подтверждает свежесть рынка', report)

    def test_balance_is_only_latest_verified_snapshot_and_unknown_is_not_rolled_forward(self):
        self.order(1, status='UNKNOWN', profit=None, amount=10)
        self.order(2, profit=5)
        status = {'at_utc': '2026-11-24T01:00:00+00:00', 'state': 'finished',
                  'demo_balance_verified': True, 'demo_balance': 123.45,
                  'deadline_utc': 1795496280, 'max_orders': 100, 'trading_halted': True}
        report = self.report(status=status)
        self.assertIn('Последний верифицированный DEMO-баланс: 123.45', report)
        self.assertNotIn('128.45', report)
        self.assertIn('предельный разрешённый лимит — 100', report)
        self.assertIn('**завершён**', report)
        for verified in (False, None, 1, 'true'):
            status['demo_balance_verified'] = verified
            self.assertIsNone(self.read(status=status)['status']['balance'])

    def test_only_fixed_event_codes_are_rendered(self):
        self.writer.executemany('INSERT INTO events VALUES (?,?)',
                               [(1200, 'DEMO_OUTCOME_UNKNOWN'),
                                (1201, 'SESSION_QuoteIdleError'),
                                (1202, 'SESSION_SECRET_ACCOUNT_TOKEN_abc'),
                                (1203, '<script>private userId</script>')])
        report = self.report()
        self.assertIn('DEMO_OUTCOME_UNKNOWN', report)
        self.assertIn('SESSION_QuoteIdleError', report)
        self.assertNotIn('SECRET_ACCOUNT', report)
        self.assertNotIn('<script>', report)
        self.assertIn('скрытых из отчёта: 2', report)

    def test_cli_missing_database_is_graceful_and_never_creates_one(self):
        absent = self.folder / 'missing'
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(['--folder', str(absent)])
        self.assertEqual(code, 2)
        self.assertFalse(absent.exists())
        self.assertNotIn('Traceback', err.getvalue())
        missing_db = self.folder / 'another.sqlite3'
        with self.assertRaises(sqlite3.OperationalError):
            open_readonly(missing_db)
        self.assertFalse(missing_db.exists())

    def test_cli_missing_or_invalid_status_writes_atomic_report_and_optional_json(self):
        self.order(1, profit=2)
        self.writer.commit()
        before = self.path.read_bytes()
        for body in (None, '{bad json', '[]'):
            with self.subTest(status=body):
                status = self.folder / 'status.json'
                if body is not None:
                    status.write_text(body, encoding='utf-8')
                else:
                    status.unlink(missing_ok=True)
                with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                    code = main(['--folder', str(self.folder), '--stats-json'])
                self.assertEqual(code, 0)
                self.assertIn('статус', (self.folder / 'report.md').read_text(encoding='utf-8'))
                stats = json.loads((self.folder / 'report_stats.json').read_text(encoding='utf-8'))
                self.assertEqual(stats['order_summary']['net'], 2)
                self.assertEqual(self.path.read_bytes(), before)
                self.assertEqual(list(self.folder.glob('*.tmp')), [])
                self.assertEqual(list(self.folder.glob('.*.tmp')), [])

    def test_cli_corrupt_database_is_graceful(self):
        self.writer.close()
        self.path.write_bytes(b'not sqlite')
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as err:
            code = main(['--folder', str(self.folder)])
        self.assertEqual(code, 1)
        self.assertFalse((self.folder / 'report.md').exists())
        self.assertNotIn('Traceback', err.getvalue())

    def test_cli_rejects_service_file_stats_targets_before_writing_report(self):
        self.writer.commit()
        report = self.folder / 'report.md'
        report.write_text('previous report', encoding='utf-8')
        db_bytes = self.path.read_bytes()
        names = ('analysis.sqlite3', 'analysis.sqlite3-wal', 'analysis.sqlite3-shm',
                 'analysis.sqlite3-journal', 'status.json', 'summary.json', 'event_schema.json',
                 'night.lock', 'stop.request', 'report.md')
        for name in names:
            with self.subTest(target=name):
                target = self.folder / name
                if not target.exists():
                    target.write_bytes(b'protected service file')
                before = target.read_bytes()
                with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                    code = main(['--folder', str(self.folder), '--stats-json', name])
                self.assertEqual(code, 2)
                self.assertEqual(target.read_bytes(), before)
                self.assertEqual(report.read_text(encoding='utf-8'), 'previous report')
                self.assertEqual(self.path.read_bytes(), db_bytes)
                if name not in ('analysis.sqlite3', 'report.md'):
                    target.unlink()

    def test_cli_handles_malformed_status_values_without_traceback(self):
        self.writer.commit()
        (self.folder / 'status.json').write_text(json.dumps({
            'state': {'unexpected': 'object'}, 'demo_balance': 'private text',
            'demo_balance_verified': True, 'at_utc': [], 'max_orders': []}), encoding='utf-8')
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as err:
            code = main(['--folder', str(self.folder)])
        self.assertEqual(code, 0)
        self.assertNotIn('Traceback', err.getvalue())
        self.assertNotIn('private text', (self.folder / 'report.md').read_text(encoding='utf-8'))


if __name__ == '__main__':
    unittest.main()
