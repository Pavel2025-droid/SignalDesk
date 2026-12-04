"""Protocol, lifecycle, and credential isolation checks using fake transports."""
import json
import queue
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from signaldesk import live


SECRET = 'private-session-do-not-emit'


def har_document(demo=1, host=live.HOST, origin='https://pocketoption.com'):
    return {'log': {'entries': [{
        'request': {'url': f'wss://{host}/socket.io/?EIO=4&transport=websocket',
                    'headers': [{'name': 'Origin', 'value': origin},
                                {'name': 'User-Agent', 'value': 'test'}]},
        '_webSocketMessages': [
            {'type': 'send', 'opcode': 1, 'data': '42' + json.dumps(['auth', {
                'isDemo': demo, 'session': SECRET, 'uid': 123}])},
            {'type': 'send', 'opcode': 1,
             'data': '42["changeSymbol",{"asset":"EURUSD_otc","period":60}]'},
        ]}]}}


class Clock:
    def __init__(self):
        self.now = 0

    def __call__(self):
        return self.now


class StopEvent:
    def __init__(self, stop_on_wait=False):
        self.flag = False
        self.delays = []
        self.stop_on_wait = stop_on_wait

    def set(self):
        self.flag = True

    def is_set(self):
        return self.flag

    def wait(self, delay):
        self.delays.append(delay)
        if self.stop_on_wait:
            self.flag = True
        return self.flag


class Socket:
    def __init__(self, messages, clock=None, finished=None):
        self.messages = list(messages)
        self.sent = []
        self.clock = clock
        self.finished = finished
        self.aborted = False
        self.closed = False

    def recv(self):
        if self.clock:
            self.clock.now += 1
        if self.messages:
            result = self.messages.pop(0)
            if isinstance(result, BaseException):
                raise result
            return result
        if self.finished:
            self.finished()
        return ''

    def send(self, data):
        self.sent.append(data)

    def abort(self):
        self.aborted = True

    def close(self, **kwargs):
        self.closed = True


def asset_row(symbol=live.ASSET, available=True, name='Test asset', category='currency'):
    return [1, symbol, name, category, 5, 90, 60, 30, 3, 1, 0, 0, [], 2000, available]


def assets_packet(rows=None):
    return '42' + json.dumps(['updateAssets', rows if rows is not None else [asset_row()]])


HANDSHAKE = ['0{"pingInterval":25000}', '40{"sid":"not-emitted"}', assets_packet(),
             '451-["successauth",{"_placeholder":true,"num":0}]', b'{"secret":"ignore"}']


def drain(feed):
    result = []
    while True:
        try:
            result.append(feed.events.get_nowait())
        except queue.Empty:
            return result


class LiveTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.path = Path(self.folder.name) / 'sample.har'
        self.path.write_text(json.dumps(har_document()), encoding='utf-8')

    def test_only_observed_demo_endpoint_origin_and_transport_are_accepted(self):
        config = live.configuration(self.path)
        self.assertEqual(config.origin, 'https://pocketoption.com')
        self.assertNotIn(SECRET, repr(config))
        cases = [har_document(demo=0), har_document(demo=True),
                 har_document(host='real-api.po.market'),
                 har_document(origin='https://attacker.example')]
        bad = har_document()
        bad['log']['entries'][0]['request']['url'] += '&session=private'
        cases.append(bad)
        for document in cases:
            with self.subTest(document=document):
                self.path.write_text(json.dumps(document))
                with self.assertRaises(live.FeedError):
                    live.configuration(self.path)

    def test_binary_attachment_survives_heartbeat_and_account_payload_is_ignored(self):
        decoder = live.QuoteDecoder()
        self.assertEqual(decoder.feed('451-["successauth",{"_placeholder":true,"num":0}]'),
                         [('successauth', None)])
        self.assertEqual(decoder.feed(b'not even JSON and contains private data'), [])
        self.assertEqual(decoder.feed('451-["updateStream",{"_placeholder":true,"num":0}]'), [])
        self.assertEqual(decoder.feed('2'), [])
        event, payload = decoder.feed(b'[["EURUSD_otc",995.25,1.1]]')[0]
        self.assertEqual(live.quotes_from_event(event, payload, 1000)[0]['ts'], 995.25)

    def test_explicit_source_time_correction_preserves_fraction_and_raw_time(self):
        quote = live.quotes_from_event('updateStream', [[live.ASSET, 8199.875, 1.1]],
                                       1000, offset=live.SOURCE_TIME_OFFSET)[0]
        self.assertEqual(quote['ts'], 999.875)
        self.assertEqual(quote['raw_ts'], 8199.875)
        self.assertEqual(live.LiveFeed(self.path).timestamp_offset, 7200)
        for offset in (True, 7200.0, 3600, -7200, 999999):
            with self.subTest(offset=offset), self.assertRaises(live.ClockError):
                live.quotes_from_event('updateStream', [], 1000, offset=offset)
            with self.assertRaises(live.ClockError):
                live.LiveFeed(self.path, timestamp_offset=offset)
        for raw in (7200, 8231):
            with self.subTest(raw=raw), self.assertRaises(live.ClockError):
                live.quotes_from_event('updateStream', [[live.ASSET, raw, 1.1]],
                                       1000, offset=7200)

    def test_wrong_source_time_is_terminal_and_does_not_autocorrect(self):
        feed = live.LiveFeed(self.path, wall_clock=lambda: 1000)
        feed._stop = StopEvent()
        socket = Socket(HANDSHAKE + ['42["updateStream",[["EURUSD_otc",15400,1.1]]]'])
        feed._connector = lambda *a, **k: socket
        feed._run()
        events = drain(feed)
        self.assertEqual(events[-1]['state'], 'error')
        self.assertIn('Неверное время источника', events[-1]['detail'])
        self.assertEqual(feed._stop.delays, [])
        self.assertFalse(any(e['type'] == 'quotes' for e in events))

    def test_malformed_frames_and_wrong_attachment_fail_closed(self):
        for value in (b'no pending', '42{"bad":true}',
                      '451-["updateStream",{"_placeholder":true,"num":1}]'):
            with self.subTest(value=value), self.assertRaises((ValueError, live.ProtocolError)):
                live.QuoteDecoder().feed(value)
        with patch.object(live, 'MAX_FRAME', 4), self.assertRaises(live.ProtocolError):
            live.QuoteDecoder().feed('42["long"]')

    def test_quote_validation_and_subsecond_precision(self):
        for ts, price in [(True, 1.1), (1000, False), (1000, -1),
                          (float('nan'), 1), (1000, float('inf')), (1031, 1), (1000, 10 ** 1000)]:
            with self.subTest(ts=ts, price=price), self.assertRaises(live.ProtocolError):
                live.quotes_from_event('updateStream', [[live.ASSET, ts, price]], 1000)
        self.assertEqual(live.quotes_from_event('updateStream', [], 1000), [])
        self.assertEqual(live.quotes_from_event('updateStream', [['OTHER', 995.5, 1]], 1000)[0]['asset'], 'OTHER')
        quotes = live.quotes_from_event('updateHistoryNewFast', {
            'asset': live.ASSET, 'history': [[900.125, 1.2], [900.875, 1.3]]}, 1000)
        self.assertEqual([q['ts'] for q in quotes], [900.125, 900.875])
        self.assertTrue(all(q['kind'] == 'history' for q in quotes))

    def test_handshake_is_read_only_and_live_requires_new_stream(self):
        clock = Clock()
        feed = live.LiveFeed(self.path, timestamp_offset=0, monotonic=clock, wall_clock=lambda: 1000)
        socket = Socket(HANDSHAKE + ['42["updateHistoryNewFast",{"asset":"EURUSD_otc","history":[[900,1.1]]}]',
                        '2', '451-["updateStream",{"_placeholder":true,"num":0}]',
                        b'[["EURUSD_otc",999.5,1.2]]'], clock, feed.stop)
        feed._connector = lambda *args, **kwargs: socket
        feed._run()
        events = drain(feed)
        states = [e['state'] for e in events if e['type'] == 'state']
        self.assertEqual(states, ['connecting', 'authenticating', 'waiting', 'live', 'stopped'])
        self.assertEqual(socket.sent[0], '40')
        self.assertEqual(json.loads(socket.sent[1][2:])[0], 'auth')
        self.assertEqual(socket.sent[2], '42["subscribeSymbol","EURUSD_otc"]')
        self.assertEqual(socket.sent[3], '42["changeSymbol",{"asset":"EURUSD_otc","period":60}]')
        self.assertEqual(socket.sent[4], '3')
        self.assertNotIn(SECRET, json.dumps(events))
        self.assertTrue(socket.closed)
        quotes = [e for e in events if e['type'] == 'quotes']
        self.assertGreater(quotes[-1]['received_monotonic'], quotes[0]['received_monotonic'])

    def test_history_only_never_looks_live_and_stale_stream_never_looks_live(self):
        feed = live.LiveFeed(self.path, timestamp_offset=0, wall_clock=lambda: 1000)
        socket = Socket(HANDSHAKE + ['42["updateStream",[["EURUSD_otc",900,1.1]]]'], finished=feed.stop)
        feed._connector = lambda *args, **kwargs: socket
        feed._run()
        states = [e['state'] for e in drain(feed) if e['type'] == 'state']
        self.assertNotIn('live', states)

    def test_auth_rejection_is_terminal_without_retry_or_exception_disclosure(self):
        sockets = []
        def connector(*args, **kwargs):
            socket = Socket(HANDSHAKE[:2] + ['42["errorauth",{"secret":"private"}]'])
            sockets.append(socket)
            return socket
        feed = live.LiveFeed(self.path, timestamp_offset=0, connector=connector)
        feed._run()
        events = drain(feed)
        self.assertEqual(len(sockets), 1)
        self.assertEqual(events[-1]['state'], 'auth_required')
        self.assertNotIn('private', json.dumps(events))

    def test_auth_watchdog_expires_even_if_heartbeats_keep_arriving(self):
        clock = Clock()
        socket = Socket(['0{}', '40{}'] + ['2'] * 30, clock)
        feed = live.LiveFeed(self.path, timestamp_offset=0, connector=lambda *a, **k: socket, monotonic=clock)
        feed._run()
        self.assertEqual(drain(feed)[-1]['state'], 'auth_required')
        self.assertTrue(socket.closed)

    def test_network_retries_are_bounded_and_delays_are_interruptible(self):
        attempts = []
        def connector(*args, **kwargs):
            attempts.append(1)
            raise OSError(SECRET)
        feed = live.LiveFeed(self.path, timestamp_offset=0, connector=connector)
        feed._stop = StopEvent()
        feed._run()
        self.assertEqual(len(attempts), 6)
        self.assertEqual(feed._stop.delays, [1, 2, 4, 8, 16])
        events = drain(feed)
        self.assertEqual(events[-1]['state'], 'error')
        self.assertNotIn(SECRET, json.dumps(events))
        feed = live.LiveFeed(self.path, timestamp_offset=0, connector=connector)
        feed._stop = StopEvent(stop_on_wait=True)
        feed._run()
        self.assertEqual(feed._stop.delays, [1])
        self.assertEqual(drain(feed)[-1]['state'], 'stopped')

    def test_http_auth_rejection_does_not_retry(self):
        error = OSError(SECRET)
        error.status_code = 403
        def connector(*args, **kwargs):
            raise error
        feed = live.LiveFeed(self.path, timestamp_offset=0, connector=connector)
        feed._stop = StopEvent()
        feed._run()
        self.assertEqual(feed._stop.delays, [])
        self.assertEqual(drain(feed)[-1]['state'], 'auth_required')

    def test_receiving_resumes_after_transport_disconnect(self):
        feed = live.LiveFeed(self.path, timestamp_offset=0, wall_clock=lambda: 1000)
        feed._stop = StopEvent()
        first = Socket(HANDSHAKE + ['42["updateStream",[["EURUSD_otc",999,1.1]]]', OSError(SECRET)])
        second = Socket(HANDSHAKE + ['42["updateStream",[["EURUSD_otc",1000,1.2]]]'], finished=feed.stop)
        sockets = iter([first, second])
        feed._connector = lambda *args, **kwargs: next(sockets)
        feed._run()
        events = drain(feed)
        states = [e['state'] for e in events if e['type'] == 'state']
        self.assertEqual(states.count('live'), 2)
        self.assertEqual(states.count('reconnecting'), 1)
        self.assertEqual(states[-1], 'stopped')
        self.assertEqual(feed._stop.delays, [1])
        self.assertTrue(first.closed and second.closed)

    def test_stream_watchdog_reconnects_even_with_heartbeats(self):
        clock = Clock()
        feed = live.LiveFeed(self.path, timestamp_offset=0, monotonic=clock)
        feed._stop = StopEvent(stop_on_wait=True)
        socket = Socket(HANDSHAKE + ['2'] * 40, clock)
        feed._connector = lambda *args, **kwargs: socket
        feed._run()
        states = [e['state'] for e in drain(feed) if e['type'] == 'state']
        self.assertIn('stale', states)
        self.assertIn('reconnecting', states)
        self.assertNotIn('live', states)
        self.assertTrue(socket.closed)

    def test_overflow_delivers_explicit_terminal_error(self):
        feed = live.LiveFeed(self.path, timestamp_offset=0)
        for i in range(feed.events.maxsize):
            feed.events.put_nowait({'type': 'quotes', 'quotes': []})
        with self.assertRaises(live.QueueOverflow):
            feed._publish({'type': 'quotes', 'quotes': []})
        feed._terminal('error')
        events = drain(feed)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]['state'], 'error')
        self.assertIn('не сохранена', events[0]['detail'])

    def test_stop_aborts_socket_and_thread_is_one_use(self):
        feed = live.LiveFeed(self.path, timestamp_offset=0)
        socket = Socket([])
        feed._socket = socket
        feed.stop()
        self.assertTrue(socket.aborted)
        self.assertFalse(feed.is_alive())
        feed.start()
        feed._thread.join(2)
        self.assertFalse(feed.is_alive())
        self.assertEqual(drain(feed)[-1]['state'], 'stopped')
        with self.assertRaises(RuntimeError):
            feed.start()

    def test_har_auth_does_not_require_a_specific_chart_or_change_symbol(self):
        document = har_document()
        document['log']['entries'][0]['_webSocketMessages'].pop()
        self.path.write_text(json.dumps(document))
        self.assertEqual(live.configuration(self.path).origin, 'https://pocketoption.com')

    def test_catalogue_uses_only_public_schema_and_validates_availability(self):
        parsed = live.assets_from_event([asset_row('#AAPL_otc', name='Apple OTC', category='stock'),
                                         asset_row('EURUSD', False)])
        self.assertEqual(parsed[0], {'symbol':'#AAPL_otc', 'name':'Apple OTC',
                                    'category':'stock', 'available':True})
        self.assertFalse(parsed[1]['available'])
        for rows in ([asset_row('bad/session')], [asset_row(available=1)],
                     [asset_row(),asset_row()], [asset_row()] * 501):
            with self.subTest(rows=rows[:1]), self.assertRaises(live.ProtocolError):
                live.assets_from_event(rows)

    def test_subscribes_all_available_symbols_and_filters_unsubscribed_quotes(self):
        rows=[asset_row(),asset_row('#AAPL_otc'),asset_row('EURUSD',False)]
        handshake=HANDSHAKE.copy();handshake[2]=assets_packet(rows)
        clock=Clock()
        feed=live.LiveFeed(self.path,timestamp_offset=0,monotonic=clock,wall_clock=lambda:1000)
        stream='42'+json.dumps(['updateStream',[[live.ASSET,999.5,1.1],['#AAPL_otc',999.5,200],['UNKNOWN',999.5,3],['EURUSD',999.5,1.2]]])
        socket=Socket(handshake+['2',stream],clock,feed.stop)
        feed._connector=lambda *a,**k:socket
        feed._run()
        events=drain(feed)
        subscribed={json.loads(p[2:])[1] for p in socket.sent if p.startswith('42["subscribeSymbol"')}
        self.assertEqual(subscribed,{live.ASSET,'#AAPL_otc'})
        self.assertEqual({q['asset'] for e in events if e['type']=='quotes' for q in e['quotes']},subscribed)
        self.assertEqual(len([e for e in events if e['type']=='assets']),1)
        self.assertNotIn(SECRET,json.dumps(events))

    def test_catalogue_update_removes_closed_symbols_and_subscribes_new_ones(self):
        clock=Clock()
        feed=live.LiveFeed(self.path,timestamp_offset=0,monotonic=clock,wall_clock=lambda:1000)
        changed=assets_packet([asset_row(live.ASSET,False),asset_row('GBPUSD_otc')])
        socket=Socket(HANDSHAKE+[changed,'2','2','42["updateStream",[["GBPUSD_otc",999.5,1.2]]]'],clock,feed.stop)
        feed._connector=lambda *a,**k:socket
        feed._run()
        sent=[json.loads(p[2:]) for p in socket.sent if p.startswith('42[')]
        self.assertIn(['unSubscribeSymbol',live.ASSET],sent)
        self.assertIn(['subscribeSymbol','GBPUSD_otc'],sent)
        self.assertIn(['changeSymbol',{'asset':'GBPUSD_otc','period':60}],sent)
        self.assertEqual(feed.asset,'GBPUSD_otc')

    def test_chart_selection_is_validated_and_sent_by_receiver_thread(self):
        clock=Clock()
        feed=live.LiveFeed(self.path,timestamp_offset=0,monotonic=clock,wall_clock=lambda:1000)
        catalogue=[asset_row(),asset_row('GBPUSD_otc'),asset_row('CLOSED',False)]
        handshake=HANDSHAKE.copy();handshake[2]=assets_packet(catalogue)
        class SelectionSocket(Socket):
            def recv(self):
                if len(self.messages)==2:
                    self_test.assertTrue(feed.select_asset('GBPUSD_otc'))
                    self_test.assertFalse(feed.select_asset('CLOSED'))
                    self_test.assertFalse(feed.select_asset('not/in/catalogue'))
                return super().recv()
        self_test=self
        socket=SelectionSocket(handshake+['2','2','2'],clock,feed.stop)
        feed._connector=lambda *a,**k:socket
        feed._run()
        commands=[json.loads(p[2:]) for p in socket.sent if p.startswith('42[')]
        self.assertIn(['changeSymbol',{'asset':'GBPUSD_otc','period':60}],commands)
        self.assertEqual(feed.asset,'GBPUSD_otc')

    def test_high_rate_quotes_are_batched_without_loss(self):
        clock=Clock()
        feed=live.LiveFeed(self.path,timestamp_offset=0,monotonic=clock,wall_clock=lambda:1000)
        class FastSocket(Socket):
            def recv(self):
                clock.now+=.005
                return super().recv()
        stream='42["updateStream",[["EURUSD_otc",999.5,1.2]]]'
        socket=FastSocket(HANDSHAKE+[stream]*100,finished=feed.stop)
        feed._connector=lambda *a,**k:socket
        feed._run()
        events=drain(feed)
        batches=[e for e in events if e['type']=='quotes']
        self.assertEqual(sum(len(e['quotes']) for e in batches),100)
        self.assertLessEqual(len(batches),3)
        self.assertTrue(all('received_monotonic' in e for e in batches))


if __name__ == '__main__':
    unittest.main()
