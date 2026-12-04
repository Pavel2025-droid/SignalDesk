"""Headless section failures must remain identifiable and independent."""
import unittest
from unittest.mock import Mock, patch

from signaldesk import app as ui


PRIVATE = 'sk-private-value-must-never-appear'


class Variable:
    def __init__(self, value=''):
        self.value = value

    def get(self):
        return self.value

    def set(self, value):
        self.value = value


class Widget:
    def __init__(self):
        self.options = {}
        self.text = ''
        self.items = []

    def configure(self, **options):
        self.options.update(options)

    def delete(self, *args):
        self.text = ''
        self.items.clear()

    def insert(self, position, text):
        self.text = text

    def winfo_width(self):
        return 480

    def winfo_height(self):
        return 360

    def create_text(self, *args, **kwargs):
        self.items.append(kwargs)

    def create_line(self, *args, **kwargs):
        self.items.append(kwargs)

    def create_rectangle(self, *args, **kwargs):
        self.items.append(kwargs)


def make_app():
    app = object.__new__(ui.App)
    app.db = ui.core.connect(':memory:')
    app.db.executemany('INSERT INTO ticks VALUES (?,?,?,?)', [
        ('EUR/USD', 100, 1.1, 'csv'),
        ('EUR/USD', 105, 1.11, 'csv'),
        ('EUR/USD', 120, 1.12, 'csv'),
    ])
    app.db.commit()
    for name in (
        'selected', 'stake', 'payout', 'status', 'balance_text', 'wins_text',
        'losses_text', 'pnl_text', 'closed_text', 'risk_text', 'chart_caption',
        'signal_asset', 'signal',
    ):
        setattr(app, name, Variable())
    app.selected.set('EUR/USD')
    app.stake.set('1')
    app.payout.set('0.92')
    app.asset_box = {}
    app.chart = Widget()
    app.history = Widget()
    app.signal_badge = Widget()
    app.candidate = None
    app.pred_id = None
    app.analysis_window = None
    app._displayed_asset = None
    app._paper_balance = 1000.0
    return app


class DashboardErrorTests(unittest.TestCase):
    def setUp(self):
        self.app = make_app()
        self.addCleanup(self.app.db.close)
        self.popup = patch.object(ui.messagebox, 'showerror').start()
        self.addCleanup(patch.stopall)

    def test_statistics_failure_is_visible_and_other_sections_continue(self):
        with patch.object(ui.core, 'trade_stats', side_effect=ValueError(PRIVATE)):
            self.app.refresh()
        self.assertEqual(self.app.wins_text.get(), 'SD-ANALYTICS-001')
        self.assertEqual(self.app.balance_text.get(), 'Ошибка')
        self.assertEqual(self.app._paper_balance, 0)
        self.assertIn('EUR/USD', self.app.chart_caption.get())
        self.assertEqual(self.app.signal_badge.options['text'], 'NO SIGNAL')
        self.assertNotIn(PRIVATE, self.app.closed_text.get())
        # A normal refresh replaces the section error rather than displaying
        # stale error codes after the data have become readable again.
        self.app.refresh()
        self.assertEqual(self.app.balance_text.get(), '$1 000.00')
        self.assertEqual(self.app.wins_text.get(), 'Победы: 0')

    def test_chart_failure_is_visible_and_does_not_break_statistics_or_signals(self):
        with patch.object(ui.core, 'recent', side_effect=RuntimeError(PRIVATE)):
            self.app.refresh()
        self.assertEqual(self.app.chart_caption.get(), 'SD-CHART-001')
        self.assertIn('SD-CHART-001', self.app.chart.items[-1]['text'])
        self.assertEqual(self.app.balance_text.get(), '$1 000.00')
        self.assertEqual(self.app.signal_badge.options['text'], 'NO SIGNAL')
        self.assertNotIn(PRIVATE, self.app.status.get())
        self.app.refresh()
        self.assertNotIn('SD-CHART-001', self.app.chart_caption.get())

    def test_signal_failure_clears_stale_entry_and_other_sections_continue(self):
        self.app.candidate = {'status': 'CANDIDATE', 'ts': 105}
        self.app.pred_id = 7
        self.app._displayed_asset = 'EUR/USD'
        with patch.object(ui.core, 'predict', side_effect=RuntimeError(PRIVATE)):
            self.app.refresh()
        self.assertEqual(self.app.signal_badge.options['text'], 'SD-SIGNAL-001')
        self.assertIsNone(self.app.pred_id)
        self.assertIsNone(self.app.candidate)
        self.assertEqual(self.app.balance_text.get(), '$1 000.00')
        self.assertIn('EUR/USD', self.app.chart_caption.get())
        self.assertNotIn(PRIVATE, self.app.signal.get())
        self.app.refresh()
        self.assertEqual(self.app.signal_badge.options['text'], 'NO SIGNAL')

    def test_empty_or_insufficient_data_is_normal_no_signal_not_an_error(self):
        self.app.refresh()
        self.assertEqual(self.app.signal_badge.options['text'], 'NO SIGNAL')
        self.assertNotIn('SD-', self.app.signal.get())
        self.popup.assert_not_called()

    def test_action_failures_have_their_own_codes_without_exception_text(self):
        cases = [
            ('load_csv', 'import_csv', 'SD-IMPORT-001'),
            ('load_news', 'import_news_csv', 'SD-NEWS-001'),
            ('save_payout', 'add_payout', 'SD-PAYOUT-001'),
            ('paper', 'open_paper', 'SD-PAPER-001'),
            ('settle', 'settle', 'SD-SETTLE-001'),
            ('calculate', 'predict', 'SD-SIGNAL-001'),
        ]
        self.app.pred_id = 1
        for action, backend, code in cases:
            with self.subTest(action=action):
                self.popup.reset_mock()
                with patch.object(ui.core, backend, side_effect=RuntimeError(PRIVATE)), \
                        patch.object(ui.filedialog, 'askopenfilename', return_value='quotes.csv'):
                    getattr(self.app, action)()
                self.assertIn(code, self.app.status.get())
                self.popup.assert_called_once()
                self.assertIn(code, self.popup.call_args.args[1])
                self.assertNotIn(PRIVATE, self.popup.call_args.args[1])

    def test_failed_signal_persistence_marks_signal_section(self):
        candidate = {'status': 'CANDIDATE', 'direction': 'UP', 'ts': 120, 'price': 1.12, 'source': 'csv'}
        with patch.object(ui.core, 'predict', return_value=candidate), \
                patch.object(ui.core, 'record_prediction', side_effect=RuntimeError(PRIVATE)):
            self.app.calculate()
        self.assertEqual(self.app.signal_badge.options['text'], 'SD-SIGNAL-001')
        self.assertIsNone(self.app.pred_id)
        self.popup.assert_called_once()

    def test_startup_wrapper_attaches_specific_code_without_private_message(self):
        for code in ('SD-DB-001', 'SD-UI-001'):
            with self.subTest(code=code), self.assertRaises(RuntimeError) as caught:
                self.app._raise_startup_error(code, RuntimeError(PRIVATE))
            self.assertEqual(caught.exception.code, code)
            self.assertIn(code, str(caught.exception))
            self.assertNotIn(PRIVATE, str(caught.exception))

    def test_unhandled_callback_has_safe_generic_code(self):
        self.app.report_callback_exception(RuntimeError, RuntimeError(PRIVATE), None)
        self.assertIn('SD-UI-999', self.app.status.get())
        self.assertNotIn(PRIVATE, self.app.status.get())
        self.popup.assert_called_once()

    def test_error_log_read_failure_is_identifiable(self):
        with patch.object(ui, 'read_error_log', side_effect=OSError(PRIVATE)):
            self.app.open_error_log()
        self.assertIn('SD-LOG-001', self.app.status.get())
        self.assertNotIn(PRIVATE, self.app.status.get())

    def test_analysis_window_creation_failure_has_ui_code(self):
        with patch.object(ui, 'AnalysisWindow', side_effect=RuntimeError(PRIVATE)):
            self.app.open_analysis()
        self.assertIn('SD-UI-001', self.app.status.get())
        self.assertNotIn(PRIVATE, self.app.status.get())


if __name__ == '__main__':
    unittest.main()
