"""Localized messages must render when strftime accepts only ASCII formats."""
from contextlib import closing
from datetime import datetime, timezone
import sqlite3
import unittest
from unittest.mock import patch

from signaldesk import news_analytics, night_report, signal_selection


class AsciiFormatDateTime(datetime):
    """Model Python 3.11's strftime under a restrictive Windows locale."""

    def strftime(self, format):
        format.encode('ascii')
        return super().strftime(format)


class TimeFormatCompatibilityTests(unittest.TestCase):
    def test_report_timestamps_keep_localized_suffix_across_moscow_midnight(self):
        cases = (
            ('2026-12-13T20:59:59', '13.12 23:59 МСК', '13.12.2026 23:59:59 МСК'),
            ('2026-12-13T21:00:00', '14.12 00:00 МСК', '14.12.2026 00:00:00 МСК'),
        )
        for utc, news_stamp, night_stamp in cases:
            timestamp = datetime.fromisoformat(utc).replace(tzinfo=timezone.utc).timestamp()
            with self.subTest(utc=utc), \
                    patch.object(news_analytics, 'datetime', AsciiFormatDateTime), \
                    patch.object(night_report, 'datetime', AsciiFormatDateTime):
                self.assertEqual(news_analytics._stamp(timestamp), news_stamp)
                self.assertEqual(night_report._stamp(timestamp), night_stamp)

    def test_selection_notices_keep_exact_time_and_text_across_moscow_midnight(self):
        for utc, local in (('2026-12-13T20:59:00', '23:59'),
                           ('2026-12-13T21:00:00', '00:00')):
            deadline = datetime.fromisoformat(utc).replace(tzinfo=timezone.utc).timestamp()
            with self.subTest(utc=utc), closing(sqlite3.connect(':memory:')) as db, \
                    patch.object(signal_selection, 'datetime', AsciiFormatDateTime):
                policy = signal_selection.SelectionPolicy(db, grace_seconds=300)
                metrics = dict(asset='EURUSD', payout=95, wins=24, n=30, hit_rate=0.8)
                slot = policy._plan(db, '1', metrics, deadline - 300, 0)
                planned = policy.pending_notices()[0]
                self.assertEqual(planned.text,
                    'План серии: EURUSD, выплата 95%. '
                    'Исторический результат: 24/30 (80.0%). '
                    f'Начало не раньше {local} МСК и через 5 минут после доставки предупреждения; '
                    'замена ждёт закрытия предыдущей серии. Это статистика прошлых результатов. '
                    'Торговые заявки не отправляются.')
                slot['current_payout'] = 91
                policy._begin_finishing(slot, deadline - 300)
                finishing = policy.pending_notices()[1]
                self.assertEqual(finishing.text,
                    'Выплата EURUSD снизилась до 91%. '
                    f'Сигналы этой серии продолжаются ещё 5 минут, до {local}:00 МСК, '
                    'в том числе при выплате ниже 92%. '
                    'После этого серия закроется; предупреждение о замене отправляется отдельно.')
                self.assertEqual(planned.payload['earliest_activation_at'], deadline)
                self.assertEqual(finishing.payload['finish_until'], deadline)


if __name__ == '__main__':
    unittest.main()
