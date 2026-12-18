"""No network. Only command reads may share a TLS session."""
import io
import json
import socket
import ssl
import unittest
from unittest.mock import Mock
from urllib.request import Request

from signaldesk.telegram_notify import TelegramClient, TelegramError, MAX_RESPONSE
from signaldesk.telegram_poll import PollTransport


class Reply(io.BytesIO):
    def __init__(self,body=b'{"ok":true,"result":[]}',status=200,will_close=False):
        super().__init__(body)
        self.length = len(body)
        self.status = status
        self.will_close = will_close


class TransportTests(unittest.TestCase):
    def setUp(self):
        self.factory=Mock()
        self.a=Mock()
        self.b=Mock()
        self.factory.side_effect=[self.a,self.b]
        self.clock=123.
        self.transport=PollTransport(factory=self.factory,clock=lambda:self.clock)
        self.transport.direct=Mock()
        self.client=TelegramClient('12345:'+'TEST'*6,opener=self.transport)
        self.addCleanup(self.transport.close)

    def test_only_read_polls_reuse(self):
        self.a.getresponse.side_effect=[Reply(),Reply()]
        for i in [3,4]:
            self.assertEqual(self.client.call('getUpdates',{'offset':i}),[])
        self.factory.assert_called_once_with('api.telegram.org',timeout=3)
        self.assertEqual(self.a.request.call_count,2)
        self.assertEqual([json.loads(c.kwargs['body'])['offset'] for c in self.a.request.call_args_list],[3,4])
        self.assertEqual(self.transport.stats['reused'],1)

    def test_caller_owned_send_still_goes_direct_once(self):
        self.transport.direct.open.side_effect=TimeoutError('PRIVATE')
        with self.assertRaises(TelegramError) as err:
            self.client.call('sendMessage',{'text':'example'})
        self.assertTrue(err.exception.uncertain)
        self.transport.direct.open.assert_called_once()
        self.factory.assert_not_called()
        self.assertEqual(self.transport.stats['polls'],0)

    def test_failed_poll_waits_for_next_external_call(self):
        self.a.getresponse.side_effect=TimeoutError('PRIVATE')
        with self.assertRaises(TelegramError) as error:self.client.call('getUpdates')
        self.assertNotIn('PRIVATE',str(error.exception)+str(self.transport.stats))
        self.assertEqual(self.transport.stats['last_failure'],'timeout')
        self.assertEqual(self.a.request.call_count,1)
        self.a.close.assert_called_once()
        self.assertEqual(self.factory.call_count,1)
        self.b.getresponse.return_value=Reply()
        self.client.call('getUpdates')
        self.assertEqual(self.factory.call_count,2)

    def test_tls_and_dns_do_not_leak_details(self):
        for exc,name in [(ssl.SSLError('SECRET'),'tls'),(socket.gaierror('SECRET'),'dns')]:
            self.factory.side_effect=exc
            with self.assertRaises(TelegramError) as error:self.client.call('getUpdates')
            self.assertEqual(self.transport.stats['last_failure'],name)
            self.assertNotIn('SECRET',str(error.exception)+json.dumps(self.transport.stats))

    def test_redirect_is_never_followed(self):
        self.a.getresponse.return_value=Reply(b'SECRET',302)
        with self.assertRaises(TelegramError) as err:self.client.call('getUpdates')
        self.assertEqual(err.exception.code,'TELEGRAM_REDIRECT_REJECTED')
        self.assertEqual(self.a.request.call_count,1)
        self.assertIsNone(self.transport.session)

    def test_rate_limit_retains_existing_error_contract(self):
        self.a.getresponse.return_value=Reply(b'{"parameters":{"retry_after":15}}',429)
        with self.assertRaises(TelegramError) as err:self.client.call('getUpdates')
        self.assertEqual(err.exception.retry_after,15)
        self.assertEqual(err.exception.code,'TELEGRAM_HTTP_429')
        self.assertEqual(self.a.request.call_count,1)

    def test_reject_oversized_and_truncated_bodies(self):
        self.a.getresponse.return_value=Reply(b'x'*(MAX_RESPONSE+1))
        self.b.getresponse.return_value=Reply()
        self.b.getresponse.return_value.length=500
        for _ in range(2):
            with self.assertRaises(TelegramError):self.client.call('getUpdates')
            self.assertIsNone(self.transport.session)

    def test_no_external_destination(self):
        with self.assertRaises(TelegramError):
            self.transport.open(Request('https://invalid.example/getUpdates',data=b'{}'),timeout=3)
        self.factory.assert_not_called()
        self.transport.direct.open.assert_not_called()

    def test_session_age_and_connection_close(self):
        self.a.getresponse.return_value=Reply()
        self.b.getresponse.return_value=Reply(will_close=True)
        self.client.call('getUpdates')
        self.clock+=301
        self.client.call('getUpdates')
        self.assertIsNone(self.transport.session)
        self.assertEqual(self.factory.call_count,2)
        self.a.close.assert_called_once()
        self.b.close.assert_called_once()
