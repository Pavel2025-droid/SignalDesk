"""Headless checks for consent, paid-call deduplication and UI thread affinity.

Widgets and clocks are replaced, not the analysis orchestration methods. No
display server, real credentials or network connection is used by these tests.
"""
import copy
import queue
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from signaldesk import assistant_ui as ui


_REAL_THREAD = threading.Thread


class Variable:
    def __init__(self, value):
        self.value = value

    def get(self):
        return self.value

    def set(self, value):
        self.value = value


class Output:
    def __init__(self):
        self.text = ''

    def configure(self, **kwargs):
        pass

    def delete(self, *args):
        self.text = ''

    def insert(self, position, value):
        self.text = value

    def get(self, *args):
        return self.text


class DeferredThread:
    """A pending worker that tests may explicitly complete."""
    def __init__(self, target, **kwargs):
        self.target = target
        self.started = False

    def start(self):
        self.started = True


def snapshot(price=1.1):
    return {
        'schema_version': 1, 'data_kind': 'historical_csv', 'source': 'csv',
        'asset': 'EUR/USD', 'as_of_ts': 100, 'as_of_utc': '1970-01-01T00:01:40+00:00',
        'quotes': [{'ts': 100, 'price': price}], 'predictions': [],
        'paper_trades': [], 'news': [],
        'statistics': {'quote_count': 1, 'first_ts': 100, 'last_ts': 100},
        'limitations': ['Historical CSV'],
    }


def window():
    """Use the real class without constructing a Tcl interpreter or widgets."""
    result = object.__new__(ui.AnalysisWindow)
    result.db = object()
    result.selected_asset = lambda: 'EUR/USD'
    result._closed = False
    result._busy = False
    result._auto_job = None
    result._poll_job = None
    result._last_success = None
    result._snapshot = None
    result._analysis_text = ''
    result._analysis_model = ''
    result._error_message = ''
    result._results = queue.Queue()
    result.api_key = Variable('sk-fake-key-only-for-tests')
    result.model = Variable('gpt-4.1-mini')
    result.interval = Variable('10')
    result.automatic = Variable(False)
    result.status = Variable('Idle')
    result.analyze_button = Mock()
    result.output = Output()
    result.after = Mock(return_value='scheduled-job')
    result.after_cancel = Mock()
    result.destroy = Mock()
    return result


class AnalysisWindowTests(unittest.TestCase):
    def setUp(self):
        self.window = window()
        self.data = snapshot()
        self.gather = patch.object(ui, 'gather_snapshot', return_value=self.data).start()
        self.analyze = patch.object(ui, 'analyze_snapshot', return_value='Проверка исторической выборки.').start()
        self.thread_factory = patch.object(ui.threading, 'Thread', side_effect=DeferredThread).start()
        self.network_lock = threading.Lock()
        patch.object(ui, '_NETWORK_REQUEST_LOCK', self.network_lock).start()
        self.addCleanup(patch.stopall)

    def finish_worker(self):
        worker = self.thread_factory.call_args
        worker.kwargs['target']()
        self.window._poll_results()

    def test_preview_is_local_and_export_does_not_include_key(self):
        self.window.preview()
        self.analyze.assert_not_called()
        self.thread_factory.assert_not_called()
        self.assertIn('EUR/USD', self.window.output.text)
        self.assertNotIn(self.window.api_key.get(), self.window.output.text)
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / 'analysis.txt'
            with patch.object(ui.filedialog, 'asksaveasfilename', return_value=str(report)):
                self.window.export_report()
            self.assertEqual(report.read_text(encoding='utf-8'), self.window.output.text)
            self.assertNotIn(self.window.api_key.get(), report.read_text(encoding='utf-8'))

    def test_manual_request_sends_once_and_repeated_click_is_blocked_while_busy(self):
        self.window.analyze_once()
        self.window.analyze_once()
        self.assertTrue(self.window._busy)
        self.thread_factory.assert_called_once()
        self.analyze.assert_not_called()  # Worker has not completed yet.
        self.finish_worker()
        self.analyze.assert_called_once_with(
            self.data, self.window.api_key.get(), model='gpt-4.1-mini',
        )
        self.assertFalse(self.window._busy)
        self.assertIn('Проверка исторической выборки.', self.window.output.text)

    def test_automatic_request_skips_data_and_model_already_successfully_analyzed(self):
        self.window.analyze_once()
        self.finish_worker()
        self.window._request_analysis(automatic=True)
        self.assertEqual(self.thread_factory.call_count, 1)
        self.assertEqual(self.analyze.call_count, 1)
        self.assertFalse(self.window._busy)

    def test_automatic_request_sends_changed_data(self):
        self.window.analyze_once()
        self.finish_worker()
        self.gather.return_value = snapshot(price=1.2)
        self.window._request_analysis(automatic=True)
        self.assertEqual(self.thread_factory.call_count, 2)
        self.finish_worker()
        self.assertEqual(self.analyze.call_count, 2)

    def test_automatic_request_sends_for_changed_model(self):
        self.window.analyze_once()
        self.finish_worker()
        self.window.model.set('another-text-model')
        self.window._request_analysis(automatic=True)
        self.assertEqual(self.thread_factory.call_count, 2)

    def test_failed_request_stops_automatic_mode_without_retry(self):
        self.window.automatic.set(True)
        self.window._auto_job = 'auto-123'
        self.analyze.side_effect = ui.AnalysisError('API сообщил о лимите запросов или баланса', 'SD-API-429')
        self.window._request_analysis(automatic=True)
        self.finish_worker()
        self.assertFalse(self.window.automatic.get())
        self.window.after_cancel.assert_called_once_with('auto-123')
        self.assertIsNone(self.window._auto_job)
        self.assertFalse(self.window._busy)
        self.assertEqual(self.analyze.call_count, 1)
        self.assertIn('SD-API-429', self.window.status.get())
        self.assertIn('SD-API-429', self.window.output.text)
        self.window._automatic_tick()
        self.assertEqual(self.analyze.call_count, 1)

    def test_disabled_automatic_mode_never_sends_or_schedules_request(self):
        self.window._automatic_tick()
        self.gather.assert_not_called()
        self.thread_factory.assert_not_called()
        self.window.after.assert_not_called()

    def test_busy_automatic_tick_only_schedules_next_check(self):
        self.window.automatic.set(True)
        self.window._busy = True
        self.window._automatic_tick()
        self.thread_factory.assert_not_called()
        self.window.after.assert_called_once_with(600_000, self.window._automatic_tick)

    def test_no_data_or_no_key_never_sends(self):
        self.gather.return_value = snapshot()
        self.gather.return_value['quotes'] = []
        self.window.automatic.set(True)
        self.window._request_analysis(automatic=True)
        self.assertFalse(self.window.automatic.get())
        self.thread_factory.assert_not_called()
        self.gather.return_value = snapshot()
        self.window.api_key.set('')
        self.window.analyze_once()
        self.thread_factory.assert_not_called()

    def test_close_cancels_timers_and_clears_session_key(self):
        self.window.automatic.set(True)
        self.window._auto_job = 'auto-123'
        self.window._poll_job = 'poll-456'
        self.window.close()
        self.assertTrue(self.window._closed)
        self.assertFalse(self.window.automatic.get())
        self.assertEqual(self.window.api_key.get(), '')
        self.assertEqual(
            [call.args[0] for call in self.window.after_cancel.call_args_list],
            ['auto-123', 'poll-456'],
        )
        self.window.destroy.assert_called_once()
        self.window._automatic_tick()
        self.thread_factory.assert_not_called()

    def test_interval_is_at_least_five_minutes_and_at_most_one_day(self):
        for value in ('0', '4', '-10', '1441', '1.5', 'abc', ''):
            with self.subTest(value=value):
                self.window.interval.set(value)
                with self.assertRaises(ValueError):
                    self.window._period_ms()
        for value, expected in (('5', 300_000), ('1440', 86_400_000)):
            with self.subTest(value=value):
                self.window.interval.set(value)
                self.assertEqual(self.window._period_ms(), expected)

    def assert_section_error(self, code):
        self.assertIn(code, self.window.status.get())
        self.assertIn(code, self.window.output.text)
        self.assertNotIn(self.window.api_key.get(), self.window.output.text)

    def test_snapshot_error_is_visible_in_report_section_without_raw_exception(self):
        self.gather.side_effect = ValueError(self.window.api_key.get())
        self.window.preview()
        self.assert_section_error('SD-REPORT-001')
        self.analyze.assert_not_called()

    def test_api_validation_and_unexpected_worker_errors_have_safe_codes(self):
        for error, code in (
            (ValueError(self.window.api_key.get()), 'SD-API-001'),
            (RuntimeError(self.window.api_key.get()), 'SD-API-500'),
        ):
            with self.subTest(code=code):
                self.analyze.side_effect = error
                self.window.analyze_once()
                self.finish_worker()
                self.assert_section_error(code)
                self.assertFalse(self.window.automatic.get())

    def test_failed_key_save_has_key_section_code_without_key_value(self):
        with patch.object(ui, 'save_api_key', side_effect=RuntimeError(self.window.api_key.get())), \
             patch.object(ui.messagebox, 'showerror') as popup:
            self.window.save_key()
        self.assert_section_error('SD-KEY-002')
        self.assertIn('SD-KEY-002', popup.call_args.args[1])

    def test_failed_key_delete_still_stops_auto_and_clears_session_key(self):
        secret = self.window.api_key.get()
        self.window.automatic.set(True)
        self.window._auto_job = 'auto-job'
        with patch.object(ui, 'delete_api_key', side_effect=RuntimeError(secret)), \
             patch.object(ui.messagebox, 'showerror') as popup:
            self.window.forget_key()
        self.assertFalse(self.window.automatic.get())
        self.assertEqual(self.window.api_key.get(), '')
        self.assertIn('SD-KEY-003', self.window.output.text)
        self.assertIn('SD-KEY-003', popup.call_args.args[1])
        self.assertNotIn(secret, self.window.output.text)
        self.window.after_cancel.assert_called_once_with('auto-job')

    def test_invalid_auto_interval_is_coded_in_panel_and_no_call_is_sent(self):
        self.window.automatic.set(True)
        self.window.interval.set('1')
        with patch.object(ui.messagebox, 'showerror'):
            self.window._toggle_automatic()
        self.assert_section_error('SD-AUTO-001')
        self.assertFalse(self.window.automatic.get())
        self.thread_factory.assert_not_called()

    def test_report_write_error_has_report_section_code(self):
        self.window.preview()
        with patch.object(ui.filedialog, 'asksaveasfilename', return_value='report.txt'), \
             patch.object(Path, 'write_text', side_effect=OSError(self.window.api_key.get())), \
             patch.object(ui.messagebox, 'showerror') as popup:
            self.window.export_report()
        self.assert_section_error('SD-REPORT-002')
        self.assertIn('SD-REPORT-002', popup.call_args.args[1])

    def test_worker_start_failure_restores_controls_and_shows_code(self):
        self.thread_factory.side_effect = RuntimeError(self.window.api_key.get())
        self.window.automatic.set(True)
        self.window.analyze_once()
        self.assert_section_error('SD-API-500')
        self.assertFalse(self.window._busy)
        self.assertFalse(self.window.automatic.get())
        self.window.analyze_button.configure.assert_called_with(state='normal')
        self.analyze.assert_not_called()
        self.assertFalse(self.network_lock.locked())

    def test_closing_and_reopening_window_does_not_overlap_paid_requests(self):
        self.window.analyze_once()
        self.assertTrue(self.network_lock.locked())
        first_worker = self.thread_factory.call_args.kwargs['target']
        self.window.close()
        reopened = window()
        reopened.analyze_once()
        self.assertEqual(self.thread_factory.call_count, 1)
        self.assertFalse(reopened._busy)
        self.assertIn('ещё выполняется', reopened.status.get())
        self.analyze.assert_not_called()
        first_worker()
        self.assertFalse(self.network_lock.locked())
        reopened.analyze_once()
        self.assertEqual(self.thread_factory.call_count, 2)
        self.thread_factory.call_args.kwargs['target']()
        reopened._poll_results()
        self.assertFalse(self.network_lock.locked())
        self.assertEqual(self.analyze.call_count, 2)

    def test_preview_render_failure_releases_process_request_lock(self):
        with patch.object(ui, 'build_local_report', side_effect=ValueError('bad-report')):
            self.window.analyze_once()
        self.assert_section_error('SD-REPORT-001')
        self.assertFalse(self.network_lock.locked())
        self.thread_factory.assert_not_called()

    def test_completed_analysis_keeps_diagnostic_when_report_rendering_fails(self):
        self.window.analyze_once()
        with patch.object(ui, 'build_local_report', side_effect=ValueError(self.window.api_key.get())):
            self.finish_worker()
        self.assert_section_error('SD-REPORT-001')
        self.assertFalse(self.window.automatic.get())

    def test_snapshot_and_sqlite_work_stay_on_caller_thread(self):
        caller = threading.get_ident()
        calls = []
        workers = []

        def gather(db, asset):
            calls.append(('gather', threading.get_ident()))
            return copy.deepcopy(self.data)

        def analyze(*args, **kwargs):
            calls.append(('api', threading.get_ident()))
            return 'Ответ'

        def thread_factory(**kwargs):
            worker = _REAL_THREAD(**kwargs)
            workers.append(worker)
            return worker

        with patch.object(ui, 'gather_snapshot', side_effect=gather), \
             patch.object(ui, 'analyze_snapshot', side_effect=analyze), \
             patch.object(ui.threading, 'Thread', side_effect=thread_factory):
            self.window.analyze_once()
            workers[0].join(timeout=3)
            self.assertFalse(workers[0].is_alive())
        self.assertEqual(calls[0], ('gather', caller))
        self.assertEqual(calls[1][0], 'api')
        self.assertNotEqual(calls[1][1], caller)
        self.window._poll_results()
        self.assertIn('Ответ', self.window.output.text)


if __name__ == '__main__':
    unittest.main()
