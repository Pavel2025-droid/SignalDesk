"""Local charts keep cohort distinctions and do not invent missing profits."""
from pathlib import Path
import tempfile
import unittest

from signaldesk import signal_dashboard as dashboard


class SignalDashboardTests(unittest.TestCase):
    def test_empty_data_has_no_fake_zero_profit_curve_or_external_resources(self):
        text=dashboard.render({}, {}, at_utc='2026-12-14T20:00:00Z')
        self.assertIn('Пока нет подтверждённых исходов',text)
        self.assertNotIn('<polyline',text)
        self.assertNotIn('https://',text)
        self.assertNotIn('<script',text)
        self.assertIn('не баланс счёта',text)

    def test_series_labels_are_escaped_and_bad_numeric_curves_are_withheld(self):
        points=[dict(due=1000,cumulative_units=.92,drawdown_units=0),
                dict(due=1060,cumulative_units=-.08,drawdown_units=1)]
        text=dashboard.chart([('<script>alert(1)</script>',points)],'cumulative_units')
        self.assertIn('&lt;script&gt;',text);self.assertNotIn('<script>',text)
        bad=[dict(due=1000,cumulative_units=float('nan'),drawdown_units=0)]
        self.assertNotIn('<polyline',dashboard.chart([('bad',bad)],'cumulative_units'))
        self.assertNotIn('<polyline',dashboard.chart([('bad',points[::-1])],'drawdown_units'))

    def test_local_atomic_report_uses_separate_telegram_and_strategy_sections(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp);(folder/'operations').mkdir()
            points=[dict(due=1000,cumulative_units=-1,drawdown_units=1)]
            value=dict(at_utc='fixture',telegram_evaluation=dict(equity_curve=points,windows={}),
                       strategy_comparison=dict(strategies={'sma3_10':dict(equity_curve=points,n_trades=1,trade_ev=-1)}))
            path=dashboard.write_dashboard(folder,value)
            text=path.read_text(encoding='utf-8-sig')
            self.assertIn('Подтверждённые Telegram-сигналы',text)
            self.assertIn('Пять замороженных стратегий',text)
            self.assertEqual(text.count('<polyline'),4)
            self.assertFalse(any(folder.rglob('*.tmp')))

    def test_individual_latency_and_rejected_sent_signal_remain_visible(self):
        text=dashboard.recent_table([dict(asset='<EURUSD>',direction='put',created=1000,
            status='REJECTED',reason='LATE_ACKNOWLEDGMENT',ack_latency=8.,outcome=None)])
        self.assertIn('8.00000',text)
        self.assertIn('LATE_ACKNOWLEDGMENT',text)
        self.assertIn('Исключён',text)
        self.assertIn('&lt;EURUSD&gt;',text)


if __name__=='__main__':unittest.main()
