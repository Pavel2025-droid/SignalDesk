"""One checked HTTPS connection for an owner's serial getUpdates loop.

Only the existing read request is pooled. No retries, extra queries or changes
to the independent sender, the durable offset or message acknowledgement.
"""
from __future__ import annotations

import http.client
import io
import re
import socket
import ssl
import time
import urllib.error
import urllib.request

from .telegram_notify import MAX_RESPONSE, TelegramError, _NoRedirect

HOST = 'api.telegram.org'
MAX_AGE = 300


class PollTransport:
    def __init__(self, *, factory=http.client.HTTPSConnection, clock=time.monotonic):
        self.factory = factory
        self.clock = clock
        self.direct = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
        self.session = None
        self.started = 0
        self.stats = dict(polls=0, connections=0, reused=0, http_ok=0, failures=0,
                          last_failure=None, last_http_ms=None)

    def close(self):
        session, self.session = self.session, None
        if session is not None:
            try:
                session.close()
            except OSError:
                pass

    def open(self, request, *, timeout):
        path = request.selector
        if (request.type != 'https' or request.host != HOST or request.get_method() != 'POST'
                or not re.fullmatch(r'/bot[0-9]{5,20}:[A-Za-z0-9_-]{20,200}/(getWebhookInfo|getUpdates|sendMessage|getMe)', path)):
            raise TelegramError('TELEGRAM_METHOD_REJECTED')
        if not path.endswith('/getUpdates'):
            return self.direct.open(request,timeout=timeout)
        self.stats['polls'] += 1
        start = self.clock()
        try:
            if self.session is not None and (start < self.started or start-self.started >= MAX_AGE):
                self.close()
            if self.session is None:
                self.session = self.factory(HOST, timeout=timeout)
                self.started = start
                self.stats['connections'] += 1
            else:
                self.stats['reused'] += 1
            self.session.request('POST', path, body=request.data, headers={
                'Content-Type':'application/json', 'Accept-Encoding':'identity', 'Connection':'keep-alive'})
            with self.session.getresponse() as response:
                status = response.status
                if 300 <= status < 400:
                    raise TelegramError('TELEGRAM_REDIRECT_REJECTED', uncertain=True)
                length = response.length
                raw = response.read(MAX_RESPONSE + 1)
                if len(raw) > MAX_RESPONSE or (length is not None and len(raw) != length):
                    raise TelegramError('TELEGRAM_RESPONSE_INVALID', uncertain=True)
                if status != 200:
                    raise urllib.error.HTTPError('',status,'',{},io.BytesIO(raw))
                if response.will_close:
                    self.close()
            self.stats['http_ok'] += 1
            return io.BytesIO(raw)
        except Exception as error:
            self.close()
            self.stats['failures'] += 1
            self.stats['last_failure'] = self._classify(error)
            if isinstance(error,(TelegramError,urllib.error.HTTPError)):
                raise
            raise TelegramError('TELEGRAM_TRANSPORT_ERROR',uncertain=True) from None
        finally:
            self.stats['last_http_ms'] = max(0, round((self.clock()-start)*1000))

    @staticmethod
    def _classify(error):
        # Never retain a URL, response text, credentials, exception or caller payload.
        for kind, code in ((TimeoutError,'timeout'),(socket.gaierror,'dns'),
                           (ssl.SSLError,'tls'),(urllib.error.HTTPError,'http'),
                           (ConnectionError,'connection'),(http.client.HTTPException,'protocol'),
                           (TelegramError,'response')):
            if isinstance(error,kind):
                return code
        return 'transport'
