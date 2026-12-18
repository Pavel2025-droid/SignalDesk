"""Offline WebSocket fixtures. Never authenticate or send network requests."""
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import websocket
from signaldesk.night import NightSession, SocketEofError, FrameIdleError, QuoteIdleError
from signaldesk import live


class Feed:
    def __init__(self, clock, frames, fail=False):
        self.clock, self.frames = clock, iter(frames)
        self.sent, self.timeout, self.closes, self.shutdowns = [], None, 0, 0
        self.fail=fail

    def send(self, value):
        self.sent.append((self.clock[0],value))
        if self.fail and value=='42["ps"]':
            raise OSError('simulated private data')

    def settimeout(self, value):
        self.timeout=value

    def recv_data(self):
        at,data=next(self.frames)
        self.clock[0]=at
        if data is None:
            raise websocket.WebSocketTimeoutException()
        if isinstance(data,tuple):
            return data
        return websocket.ABNF.OPCODE_TEXT,data.encode()

    def recv(self):
        op,data=self.recv_data()
        return data.decode() if op==websocket.ABNF.OPCODE_TEXT else ''

    def close(self,timeout):
        self.closes+=1

    def shutdown(self):
        self.shutdowns+=1


OPEN=[(0,'0{}'),(0,'40{}'),(1,'42["successauth",{}]')]
END=(websocket.ABNF.OPCODE_CLOSE,b'\x03\xe8PRIVATE REASON')
KEEP='42["ps"]'


class CollectorConnectionTests(unittest.TestCase):
    def setUp(self):
        folder=tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path=Path(folder.name)
        self.clock=[0.]
        self.session=NightSession('unused',self.path,1000,max_trades=0,defer_final_report=True)
        self.addCleanup(self.session.research.db.close)
        self.auth=SimpleNamespace(url='wss://demo.invalid/',origin='https://demo.invalid',
                                  user_agent='test',auth='42["auth",{"isDemo":1}]')

    def run_feed(self,frames,error=SocketEofError,fail=False):
        self.clock[0]=0
        feed=Feed(self.clock,frames,fail)
        with patch('signaldesk.night.live.configuration',return_value=self.auth), \
             patch('signaldesk.night.websocket.create_connection',return_value=feed), \
             patch('signaldesk.night.time.time',side_effect=lambda:self.clock[0]+300), \
             patch('signaldesk.night.time.monotonic',side_effect=lambda:self.clock[0]), \
             self.assertRaises(error):
            self.session.session()
        self.assertIsNone(self.session.socket)
        self.assertEqual(feed.closes,1)
        return feed

    def test_idle_heartbeat_and_transport_pong_have_separate_clocks(self):
        f=self.run_feed(OPEN+[(2,'2'),(3,'3'),(21.9,'2'),(22,'3'),(36,'2'),(42,'3'),(43,END)])
        self.assertEqual([at for at,m in f.sent if m==KEEP],[2,22,42])
        self.assertEqual([at for at,m in f.sent if m=='3'],[2,21.9,36])
        self.assertFalse(any('openOrder' in m for _,m in f.sent))
        self.assertEqual(f.shutdowns,1)
        status=self.session.checkpoint()
        self.assertEqual(status['collector_connection']['last_peer_close'],1000)
        self.assertEqual(status['collector_connection']['keepalives_sent'],3)
        self.assertNotIn('PRIVATE',json.dumps(status))

    def test_no_heartbeat_before_auth_or_after_failed_auth(self):
        f=self.run_feed(OPEN[:2]+[(4,'2'),(13,'42["failauth",{}]')],live.AuthError)
        self.assertNotIn(KEEP,[m for _,m in f.sent])

    def test_no_heartbeat_in_order_capable_mode(self):
        self.session.allow_demo_orders=True
        self.session.defer_final_report=False
        f=self.run_feed(OPEN+[(2,'2'),(23,'2'),(28,END)])
        self.assertNotIn(KEEP,[m for _,m in f.sent])

    def test_no_catchup_burst_and_reset_on_reconnect(self):
        f=self.run_feed(OPEN+[(2,'2'),(35,'3'),(36,'2'),(37,END)])
        self.assertEqual([at for at,m in f.sent if m==KEEP],[2,35])
        f=self.run_feed(OPEN+[(2,'2'),(3,(8,b''))])
        self.assertEqual([at for at,m in f.sent if m==KEEP],[2])
        info=self.session.checkpoint()['collector_connection']
        self.assertEqual(info['connections'],2)
        self.assertIsNone(info['last_peer_close'])
        self.assertEqual(info['keepalives_sent'],1)

    def test_local_send_does_not_refresh_frame_watchdog(self):
        f=self.run_feed(OPEN+[(2,None),(24,None),(42,None)],FrameIdleError)
        self.assertEqual([at for at,m in f.sent if m==KEEP],[2,24])

    def test_server_heartbeats_do_not_substitute_for_fresh_prices(self):
        row=[0]*19
        row[1]='EURUSD_otc'
        row[2]='EUR/USD OTC'
        row[3]='currency'
        row[14]=True
        row[15]=[{'time':60}]
        assets='42'+json.dumps(['updateAssets',[row]])
        f=self.run_feed(OPEN+[(2,assets),(3,'2'),(22,'2'),(41,'2'),(46,'2')],QuoteIdleError)
        self.assertEqual([at for at,m in f.sent if m==KEEP],[2,22])
        self.assertEqual(self.session.latest,{})

    def test_failed_heartbeat_closes_socket_and_does_not_count_success(self):
        f=self.run_feed(OPEN+[(2,'2'),(3,END)],OSError,fail=True)
        status=self.session.checkpoint()
        self.assertEqual(f.shutdowns,1)
        self.assertEqual(status['collector_connection']['keepalives_sent'],0)
        self.assertNotIn('private data',json.dumps(status))

    def test_binary_frames_retain_data_type(self):
        f=self.run_feed(OPEN+[(2,'451-["updateStream",{"_placeholder":true,"num":0}]'),
                              (2.5,(2,b'[]')),(3,END)])
        self.assertEqual(f.shutdowns,1)
        self.assertEqual(self.session.latest,{})
