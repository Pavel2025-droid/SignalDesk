import unittest
import json
import hashlib
from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile

from signaldesk import audit_metrics as metrics


class AuditMetricsTests(unittest.TestCase):
    def test_expectation_profit_factor_and_path_drawdown(self):
        result=metrics.return_summary([.92,-1,-1,.92])
        self.assertAlmostEqual(result['mean_r'],-.04)
        self.assertAlmostEqual(result['profit_factor'],.92)
        self.assertEqual(result['max_drawdown_additive_r'],2)
        self.assertAlmostEqual(result['average_win_r'],.92)
        self.assertEqual(result['average_loss_r'],-1)

    def test_tie_and_cost_and_payout_units(self):
        self.assertAlmostEqual(metrics.unit_return('WIN',.92,.05),.87)
        self.assertEqual(metrics.unit_return('LOSS',.92,.05),-1.05)
        self.assertEqual(metrics.unit_return('TIE',.92,.05),-.05)
        for payout in (92,0,-1,float('nan')):
            with self.assertRaises(ValueError):metrics.unit_return('WIN',payout)

    def test_fixed_expiry_direction_does_not_use_intrabar_barriers(self):
        self.assertEqual(metrics.fixed_expiry_outcome(100,101,'put'),'LOSS')
        self.assertEqual(metrics.fixed_expiry_outcome(100,101,'call'),'WIN')
        self.assertEqual(metrics.fixed_expiry_outcome(100,100,'put'),'TIE')

    def test_alternate_direction_uses_verified_label_without_fabricating_price(self):
        row=dict(direction='call',verified_outcome='WIN',verified_exit=None)
        self.assertEqual(metrics.alternate_direction_outcome(row,'put'),'LOSS')
        self.assertEqual(metrics.alternate_direction_outcome(row,'call'),'WIN')
        self.assertEqual(metrics.alternate_direction_outcome(dict(row,verified_outcome='TIE'),'put'),'TIE')

    def test_ties_remain_zero_return_and_pay_scenario_cost(self):
        rows=[dict(asset='EURUSD',created=3600*i,model='m',direction='call',entry=1,
                   verified_outcome=label) for i,label in enumerate(('WIN','LOSS','TIE'),1)]
        result=metrics.forecast_diagnostics(rows,.92,.05)
        self.assertEqual(result['returns']['n'],3)
        self.assertEqual(result['tie_count'],1)
        self.assertAlmostEqual(result['returns']['mean_r'],(-.08-.15)/3)
        self.assertAlmostEqual(result['scenario']['break_even_win_rate'],(.6666666666666667+.05)/(.6666666666666667*1.92))

    def test_seeded_baseline_is_outcome_and_order_independent(self):
        row=dict(asset='EURUSD',model='m',created=1000,due=1060,entry_ts=1000,entry=1,direction='call')
        self.assertEqual(metrics.seeded_direction(row),metrics.seeded_direction(dict(row,verified_exit=2,verified_outcome='WIN')))
        self.assertEqual(metrics.seeded_direction(row),metrics.seeded_direction(dict(row,verified_exit=.5,verified_outcome='LOSS')))

    def test_scenario_is_separate_from_actual_pnl_and_baseline_uses_same_sample(self):
        rows=[dict(asset='EURUSD',model='m',created=7200+3600*i,due=7260+3600*i,entry_ts=7200+3600*i,
                   entry=1,direction='call',verified_outcome='WIN' if i%2 else 'LOSS',verified_exit=1.1 if i%2 else .9,
                   previous_closed_direction='put') for i in range(4)]
        result=metrics.forecast_diagnostics(rows)
        self.assertIsNone(result['actual_historical_prediction_pnl'])
        self.assertAlmostEqual(result['returns']['mean_r'],-.04)
        self.assertAlmostEqual(result['scenario']['break_even_win_rate'],1/1.92)
        previous=result['paired_baselines']['previous_closed_candle_direction']
        self.assertEqual(previous['matched_n'],4)
        self.assertEqual(previous['paired_mean_difference_r'],0)
        self.assertEqual(result['by']['confidence']['UNRECORDED']['n'],4)

    def test_block_bootstrap_keeps_joint_assets_together(self):
        rows=[dict(created=t,value=v) for t,v in ((100,0),(100,0),(3700,1),(3700,1))]
        first=metrics.block_interval(rows,lambda row:row['value'])
        self.assertEqual(first,metrics.block_interval(rows,lambda row:row['value']))
        self.assertEqual(first['blocks'],2)
        self.assertEqual((first['lower'],first['upper']),(0,1))

    def test_recorded_order_returns_normalize_actual_stakes(self):
        rows=[dict(status='CLOSED',profit=.92,amount=1,created=1,closed=3,broker_id='a'),
              dict(status='CLOSED',profit=-3,amount=3,created=2,closed=4,broker_id='b'),
              dict(status='UNKNOWN',profit=None,amount=9,created=3,broker_id='c')]
        result=metrics.order_diagnostics(rows)
        self.assertEqual(result['closed_usable'],2)
        self.assertEqual(result['excluded'],1)
        self.assertAlmostEqual(result['recorded_profit_virtual'],-2.08)
        self.assertAlmostEqual(result['returns']['mean_r'],-.04)

    def test_empty_and_invalid_returns(self):
        self.assertIsNone(metrics.return_summary([])['mean_r'])
        self.assertIsNone(metrics.return_summary([1])['profit_factor'])
        with self.assertRaises(ValueError):metrics.return_summary([float('inf')])

    def test_offline_export_round_trip_uses_only_verified_rows(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'records.sqlite3'
            with closing(sqlite3.connect(path)) as db,db:
                db.execute('CREATE TABLE forecasts(key_id TEXT,asset TEXT,model TEXT,created REAL,due REAL,entry_ts REAL,entry REAL,direction TEXT,independent_verified INTEGER,verified_outcome TEXT,verified_exit REAL,formation_closes_10_json TEXT,prior_candle_direction TEXT,prior_bar_complete INTEGER,regime_efficiency REAL)')
                for i in range(3):
                    db.execute('INSERT INTO forecasts VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                        (str(i),'EURUSD','m',7200+i*3600,7260+i*3600,7200+i*3600,1,'call',int(i<2),'WIN' if i==1 else 'LOSS',1.1 if i==1 else .9,json.dumps([1]*10),'put',1,.7))
            report=metrics.build_metrics(path)
            self.assertEqual(report['n'],2)
            self.assertIsNone(report['recorded_demo_orders'])
            self.assertEqual(report['binary_payout_scenarios']['0']['by']['regime']['TREND']['n'],2)
            self.assertIn('Это не расстояние до ATR-стопа',metrics.render_metrics(report))
            delta_path=Path(folder)/'delta.json'
            delta=dict(coverage_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),removed_keys=[dict(key_id='1')],unresolved_keys=[])
            delta_path.write_text(json.dumps(delta),encoding='utf-8')
            corrected=metrics.build_metrics(path,delta_path=delta_path)
            self.assertEqual(corrected['n'],1)
            self.assertEqual(corrected['binary_payout_scenarios']['0']['returns']['mean_r'],-1)
            delta['coverage_sha256']='wrong_file'
            delta_path.write_text(json.dumps(delta),encoding='utf-8')
            with self.assertRaises(ValueError):metrics.build_metrics(path,delta_path=delta_path)
            with closing(sqlite3.connect(path)) as db,db:
                db.execute('ALTER TABLE forecasts ADD COLUMN label_independent_verified INTEGER DEFAULT 1')
                db.execute('ALTER TABLE forecasts ADD COLUMN price_verified_outcome TEXT')
                db.execute("UPDATE forecasts SET price_verified_outcome=CASE WHEN key_id='2' THEN 'TIE' ELSE verified_outcome END")
            price=metrics.build_metrics(path,cohort='price-label')
            self.assertEqual(price['n'],3)
            self.assertEqual(price['binary_payout_scenarios']['0']['tie_count'],1)
            self.assertAlmostEqual(price['binary_payout_scenarios']['0']['returns']['mean_r'],-.08/3)


if __name__=='__main__':unittest.main()
