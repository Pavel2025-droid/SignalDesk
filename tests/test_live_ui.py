"""GUI integration with a fake feed, real in-memory SQLite and controllable clocks."""
import queue
import unittest
from unittest.mock import Mock, patch
from test_dashboard_errors import make_app, Variable, Widget
from signaldesk.live_store import LiveStore, LIVE_PREFIX
from signaldesk import app as ui


class LiveUITests(unittest.TestCase):
    def setUp(self):
        self.app = make_app()
        self.addCleanup(self.app.db.close)
        self.app.live_store = LiveStore(self.app.db)
        self.app.selected.set(LIVE_PREFIX+'EURUSD_otc')
        self.app._feed = Mock(asset='EURUSD_otc')
        self.app._feed.is_alive.return_value = True
        self.app._feed.events = queue.Queue()
        self.app._live_state = 'waiting'
        self.app._live_detail = 'Ожидание'
        self.app._stream_ts = self.app._stream_received = None
        self.app._live_count = 0
        self.app._catalog = {}
        self.app._latest_by_asset = {}
        self.app.market_window = None
        self.app._live_stopping = False
        self.app._closing = False
        self.app.live_text = Variable()
        self.app.chart_source = Variable()
        self.app.live_label = Widget()
        self.app.live_button = Widget()
        for name in ('calculate_button','paper_button','settle_button','payout_button','analysis_button'):
            setattr(self.app,name,Widget())
        self.app.after = Mock(return_value='timer')
        self.app.after_cancel = Mock()
        self.app.destroy = Mock()
        self.clock = patch.object(ui.time,'time',return_value=1001).start()
        self.mono = patch.object(ui.time,'monotonic',return_value=11).start()
        self.addCleanup(patch.stopall)

    def batch(self, ts=1000.5, kind='stream', received=10):
        return {'type':'quotes', 'quotes':[{'asset':'EURUSD_otc','ts':ts,'price':1.1,'kind':kind}],
                'received_monotonic':received}

    def test_real_worker_contract_updates_chart_and_live_badge(self):
        self.app._feed.events.put(self.batch())
        self.app._feed.events.put({'type':'state','state':'live','detail':'Онлайн'})
        self.app._poll_live()
        self.assertEqual(self.app.signal_badge.options['text'],'LIVE')
        self.assertIn('1.100000',self.app.chart_caption.get())
        self.assertEqual(self.app.paper_button.options['state'],'disabled')
        self.assertEqual(self.app.analysis_button.options['state'],'disabled')
        self.assertEqual(self.app._stream_received,10)

    def test_old_backlog_history_and_disconnect_never_show_live(self):
        for state, batch in [('live',self.batch(received=0)),('waiting',self.batch(kind='history')),
                             ('reconnecting',self.batch())]:
            with self.subTest(state=state):
                self.app._stream_ts = self.app._stream_received = None
                self.app._latest_by_asset = {}
                self.app._feed.events.put(batch)
                self.app._feed.events.put({'type':'state','state':state,'detail':'Ожидание'})
                self.app._poll_live()
                self.assertEqual(self.app.signal_badge.options['text'],'ОЖИДАНИЕ')

    def test_live_cannot_call_historical_trading_or_openai(self):
        with patch.object(ui.core,'predict') as predict, patch.object(ui.core,'open_paper') as paper, \
             patch.object(ui.core,'settle') as settle, patch.object(ui,'AnalysisWindow') as analysis:
            self.app.calculate(); self.app.paper(); self.app.settle(); self.app.open_analysis()
            for action in (predict,paper,settle,analysis): action.assert_not_called()

    def test_close_stops_feed_and_cancels_timer_without_join(self):
        self.app._poll_id='timer'
        self.app.on_close()
        self.app._feed.stop.assert_called_once()
        self.app.after_cancel.assert_called_once_with('timer')
        self.app.destroy.assert_called_once()

    def test_store_failure_stops_feed_and_hides_exception(self):
        self.app._feed.events.put(self.batch())
        with patch.object(self.app.live_store,'add',side_effect=RuntimeError('secret-session')):
            self.app._poll_live()
        self.app._feed.stop.assert_called_once()
        self.assertEqual(self.app._live_state,'error')
        self.assertIn('SD-LIVE-001',self.app.status.get())
        self.assertNotIn('secret-session',self.app.status.get())

    def test_pending_live_event_cannot_undo_user_disconnect(self):
        self.app._feed.events.put(self.batch())
        self.app._feed.events.put({'type':'state','state':'live','detail':'Онлайн'})
        self.app.toggle_live()
        self.app._poll_live()
        self.assertEqual(self.app._live_state,'stopped')
        self.assertEqual(self.app.signal_badge.options['text'],'ОЖИДАНИЕ')

    def test_finished_disconnect_has_final_text_and_error_is_not_lost(self):
        self.app._feed.is_alive.return_value = False
        self.app._live_state = 'stopped'
        self.app._update_live_display()
        self.assertIn('остановлено',self.app.live_text.get())
        self.app._live_state = 'error'
        self.app._live_detail = 'Ошибка данных'
        self.app._update_live_display()
        self.assertIn('Ошибка данных',self.app.live_text.get())

    def test_each_asset_has_independent_freshness_and_chart(self):
        first = self.batch()
        second = {'type':'quotes', 'received_monotonic':10,
                  'quotes':[{'asset':'GBPUSD_otc','ts':900,'price':1.3,'kind':'stream'}]}
        self.app._feed.events.put(first)
        self.app._feed.events.put(second)
        self.app._feed.events.put({'type':'state','state':'live','detail':'Онлайн'})
        self.app._poll_live()
        self.assertTrue(self.app._live_fresh())
        self.app.selected.set(LIVE_PREFIX+'GBPUSD_otc')
        self.app.refresh()
        self.assertFalse(self.app._live_fresh())
        self.assertEqual(self.app.signal_badge.options['text'],'ОЖИДАНИЕ')
        self.assertIn('1.300000', self.app.chart_caption.get())

    def test_catalog_contains_closed_assets_without_claiming_live_price(self):
        self.app._feed.events.put({'type':'assets','assets':[
            {'symbol':'EURUSD_otc','name':'EUR/USD OTC','category':'currency','available':False},
            {'symbol':'#AAPL','name':'Apple','category':'stock','available':True}]})
        self.app._feed.events.put(self.batch())
        self.app._feed.events.put({'type':'state','state':'live','detail':'Онлайн'})
        self.app._poll_live()
        self.assertIn(LIVE_PREFIX+'#AAPL',self.app.asset_box['values'])
        self.assertFalse(self.app._live_fresh())
        self.assertIn('закрыт', self.app.signal.get())


if __name__=='__main__': unittest.main()
