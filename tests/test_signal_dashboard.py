"""Local charts keep cohort distinctions and do not invent missing profits."""
from pathlib import Path
import tempfile
import unittest

from signaldesk import signal_dashboard as dashboard


class SignalDashboardTests(unittest.TestCase):
    def test_expired_demo_does_not_inherit_the_activation_enabled_claim(self):
        text=dashboard.render({}, {},execution=dict(state='expired',requested_enabled=True,active=False))
        self.assertIn('Срок DEMO-сессии истёк',text)
        self.assertIn('не означает совершённые сделки',text)
        self.assertNotIn('Процесс ограниченной DEMO-сессии подтверждён',text)
        hostile=dashboard.execution_panel(dict(state='<script>private-secret</script>'))
        self.assertNotIn('private-secret',hostile)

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


    def test_isolated_recent_candle_training_only(self):
        import json
        from signaldesk import shadow_live
        with tempfile.TemporaryDirectory() as tmp:
            folder=Path(tmp).resolve()
            (folder/'learning').mkdir()
            path=folder/'learning/candles.json'
            data=dict(version='paper_candle_training_v1',mode='SHADOW_ONLY',as_of=1000,
                      source_key=shadow_live.source_key(folder/'analysis.sqlite3'),
                      trading_enabled=False,eligible_for_live=False,runs={})
            for p,h in ((120,60),(120,120),(300,60),(300,300)):
                data['runs'][f'{p}_{h}']=dict(state='waiting',period=p,horizon=h,n=20,times=2,
                                              minimum_rows=500,minimum_times=30,secret='PRIVATE')
            path.write_text(json.dumps(data))
            result=dashboard._training(folder,1010)
            self.assertEqual(len(result),4)
            self.assertNotIn('PRIVATE',str(result))
            self.assertIsNone(dashboard._training(folder,999))
            self.assertIsNone(dashboard._training(folder,2201))
            data['source_key']='other'
            path.write_text(json.dumps(data))
            self.assertIsNone(dashboard._training(folder,1010))


if __name__=='__main__':unittest.main()
