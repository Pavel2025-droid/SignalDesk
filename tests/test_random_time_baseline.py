"""Randomize entry minutes before reading outcomes; all I/O is synthetic."""
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from signaldesk.random_time_baseline import (
    build_random_time_baseline,plan_targets,random_direction,resolve_source,score_targets,
    prepare_quote_cache,
)


MINUTE=90000
TARGET=MINUTE+5


class RandomTimeBaselineTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.source=self.root/'analysis.sqlite3';self.records=self.root/'records.sqlite3'
        self.db=sqlite3.connect(self.source);self.addCleanup(self.db.close)
        self.db.execute('CREATE TABLE quotes(asset TEXT,ts REAL,price REAL,kind TEXT,received REAL,PRIMARY KEY(asset,ts))')
        self.record_db=sqlite3.connect(self.records);self.addCleanup(self.record_db.close)
        self.record_db.executescript('CREATE TABLE metadata(key TEXT,value TEXT);CREATE TABLE forecasts(asset TEXT,source TEXT,verified_source TEXT,created REAL,due REAL,independent_verified INTEGER)')
        self.as_of=MINUTE+600
        self.record_db.execute('INSERT INTO metadata VALUES (?,?)',
            ('original_at_utc',json.dumps(datetime.fromtimestamp(self.as_of,timezone.utc).isoformat())))
        self.record_db.execute('INSERT INTO forecasts VALUES (?,?,?,?,?,1)',
                              ('EURUSD',str(self.source),str(self.source),MINUTE,MINUTE+60))
        self.record_db.commit()

    def quotes(self,*,history=False,flat=False,exit_price=100.3):
        rows=[]
        for index in range(10):
            minute=MINUTE-600+index*60;price=100+index*.01 if not flat else 100
            rows += [(minute+1,price,minute+1.1),(minute+59,price+.006 if not flat else price,minute+59.1)]
        rows += [(TARGET,100.2,TARGET),(TARGET+60,exit_price,TARGET+60.1)]
        for ts,price,received in rows:
            self.db.execute('INSERT OR REPLACE INTO quotes VALUES (?,?,?,?,?)',
                            ('EURUSD',ts,price,'history' if history and ts<TARGET else 'stream',received))
        self.db.commit()
        return sorted(rows)

    def target(self,**extra):
        return dict(source=str(self.source),asset='EURUSD',created=TARGET,due=TARGET+60,
                    random_direction=random_direction('EURUSD',str(self.source),TARGET),**extra)

    def build(self,**options):
        self.db.commit();self.record_db.commit()
        return build_random_time_baseline(self.records,**options)

    def test_uniform_minute_targets_are_unique_seeded_and_differ_from_forecast_times(self):
        groups=[dict(asset='EURUSD',source='S',first_created=MINUTE+.7,last_created=MINUTE+600+.8,verified_n=3)]
        a=plan_targets(groups,self.as_of+1000);b=plan_targets(groups,self.as_of+1000)
        self.assertEqual(a,b)
        targets=[r['created'] for r in a['targets']]
        self.assertEqual(len(targets),3)
        self.assertEqual(len(set(targets)),3)
        self.assertTrue(all(t%60==5 for t in targets))
        self.assertTrue(all(t not in (MINUTE+.7,MINUTE+600+.8) for t in targets))
        self.assertEqual(a['frames'][0]['frame_minutes'],11)
        self.assertFalse(a['frames'][0]['frame_census'])

    def test_adding_another_group_does_not_change_existing_groups_draws(self):
        a=dict(asset='EURUSD',source='S',first_created=MINUTE,last_created=MINUTE+600,verified_n=3)
        b=dict(a,asset='GBPUSD')
        old=plan_targets([a],self.as_of+1000)['targets']
        both=plan_targets([b,a],self.as_of+1000)['targets']
        self.assertEqual(old,[row for row in both if row['asset']=='EURUSD'])

    def test_census_and_optional_cap_are_explicit(self):
        group=dict(asset='EURUSD',source='S',first_created=MINUTE,last_created=MINUTE+120,verified_n=100)
        census=plan_targets([group],self.as_of)
        self.assertEqual(len(census['targets']),3)
        self.assertTrue(census['frames'][0]['frame_census'])
        capped=plan_targets([group],self.as_of,max_per_group=2)
        self.assertEqual(len(capped['targets']),2)
        self.assertFalse(capped['frames'][0]['frame_census'])

    def test_grid_waits_until_entire_five_second_settlement_window_mature(self):
        group=dict(asset='EURUSD',source='S',first_created=MINUTE,last_created=MINUTE,verified_n=1)
        self.assertEqual(plan_targets([group],MINUTE+69.99)['targets'],[])
        self.assertEqual(len(plan_targets([group],MINUTE+70)['targets']),1)

    def test_common_cohort_compares_three_rules_at_same_actual_entry_and_exit(self):
        self.quotes();result=self.build()
        self.assertEqual(result['planned_targets'],1)
        self.assertEqual(result['common_targets'],1)
        row=result['rows'][0]
        self.assertEqual(row['created'],TARGET)
        self.assertEqual(row['entry_ts'],TARGET)
        self.assertEqual(row['exit_ts'],TARGET+60)
        self.assertEqual(row['directions']['sma3_10'],'call')
        self.assertEqual(row['directions']['previous_closed_candle'],'call')
        self.assertAlmostEqual(row['returns_92']['sma3_10'],.92)
        self.assertAlmostEqual(row['paired_sma_minus_random'],row['returns_92']['sma3_10']-row['returns_92']['seeded_random_direction'])
        self.assertTrue(result['selection_reconciles'])

    def test_changed_future_prices_do_not_change_selected_targets_or_random_direction(self):
        self.quotes();before=self.build()
        self.db.execute('UPDATE quotes SET price=99.9 WHERE ts=?',(TARGET+60,));self.db.commit()
        after=self.build()
        self.assertEqual(before['selection_sha256'],after['selection_sha256'])
        self.assertEqual(before['rows'][0]['random_direction'],after['rows'][0]['random_direction'])
        self.assertNotEqual(before['rows'][0]['outcomes']['sma3_10'],after['rows'][0]['outcomes']['sma3_10'])

    def test_no_entry_history_or_exit_are_separate_and_not_resampled(self):
        original=self.quotes()
        cases=[('NO_ENTRY',[q for q in original if q[0]!=TARGET]),
               ('NO_COMPLETE_PRIOR_STREAM_HISTORY',[q for q in original if q[0]!=MINUTE-600+1]),
               ('NO_CAUSAL_EXIT',[q for q in original if q[0]!=TARGET+60])]
        for reason,quotes in cases:
            with self.subTest(reason=reason):
                scored=score_targets([self.target()],quotes,self.as_of)
                self.assertEqual(scored['rows'],[])
                self.assertEqual(scored['status_counts'],{reason:1})
                self.assertEqual(scored['rejected_samples'][0]['created'],TARGET)

    def test_history_bars_do_not_complete_stream_context(self):
        self.quotes(history=True);result=self.build()
        self.assertEqual(result['status_counts'],{'NO_COMPLETE_PRIOR_STREAM_HISTORY':1})
        self.assertEqual(result['common_targets'],0)

    def test_entry_is_last_observation_known_by_created_not_later_received_tick(self):
        quotes=self.quotes();quotes=[q for q in quotes if q[0]!=TARGET]
        quotes += [(TARGET-1,100.2,TARGET-.9),(TARGET-.1,999,TARGET+.1)]
        row=score_targets([self.target()],sorted(quotes),self.as_of)['rows'][0]
        self.assertEqual(row['entry_ts'],TARGET-1)
        self.assertEqual(row['entry'],100.2)

    def test_first_finite_exit_is_frozen_before_causal_validation(self):
        quotes=[q for q in self.quotes() if q[0]!=TARGET+60]
        # Skipping the first late price would select the later opposite result.
        quotes += [(TARGET+60.1,999,TARGET+65.1),(TARGET+61,99.9,TARGET+61.2)]
        result=score_targets([self.target()],sorted(quotes),self.as_of)
        self.assertEqual(result['rows'],[])
        self.assertEqual(result['status_counts'],{'NO_CAUSAL_EXIT':1})

    def test_loader_does_not_hide_first_exit_received_after_report_asof(self):
        self.quotes()
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?',(self.as_of+10,TARGET+60))
        self.db.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',('EURUSD',TARGET+61,99.9,'stream',TARGET+61.2))
        result=self.build()
        self.assertEqual(result['common_targets'],0)
        self.assertEqual(result['status_counts'],{'NO_CAUSAL_EXIT':1})

    def test_after_window_exit_does_not_settle_target(self):
        quotes=[q for q in self.quotes() if q[0]!=TARGET+60]
        quotes += [(TARGET+66,100.3,TARGET+66.1)]
        self.assertEqual(score_targets([self.target()],sorted(quotes),self.as_of)['status_counts'],{'NO_CAUSAL_EXIT':1})

    def test_nearflat_and_previous_doji_attrition_are_explicit(self):
        flat=self.quotes(flat=True)
        self.assertEqual(score_targets([self.target()],flat,self.as_of)['status_counts'],{'NEAR_FLAT_SMA':1})
        self.db.execute('DELETE FROM quotes');trending=self.quotes()
        doji=[(ts,100.09 if ts==MINUTE-1 else price,received) for ts,price,received in trending]
        self.assertEqual(score_targets([self.target()],doji,self.as_of)['status_counts'],{'PREVIOUS_CANDLE_DOJI':1})

    def test_ties_remain_in_common_cohort_at_zero_return(self):
        self.quotes(exit_price=100.2);result=self.build()
        self.assertEqual(result['status_counts'],{'COMMON_TIE_RETAINED':1})
        self.assertEqual(result['common_targets'],1)
        self.assertTrue(all(value==0 for value in result['rows'][0]['returns_92'].values()))

    def test_archive_without_original_is_counted_not_extracted(self):
        label='backup.zip::LocalData/overnight/analysis.sqlite3'
        self.record_db.execute('UPDATE forecasts SET source=?,verified_source=?',(label,label));self.record_db.commit()
        result=self.build()
        self.assertEqual(result['status_counts'],{'UNSUPPORTED_ARCHIVE_NO_UNIQUE_ORIGINAL':1})
        self.assertTrue(result['selection_reconciles'])
        self.assertEqual(result['common_targets'],0)

    def test_archive_resolution_requires_one_named_available_original(self):
        folder=self.root/'overnight';folder.mkdir();path=folder/'analysis.sqlite3';path.write_bytes(b'not opened')
        resolved,alias,error=resolve_source('backup.zip::LocalData/overnight/analysis.sqlite3',[str(path)])
        self.assertEqual(resolved,path.resolve())
        self.assertTrue(alias);self.assertIsNone(error)

    def test_duplicate_source_copies_do_not_duplicate_selected_target(self):
        self.quotes();copy=self.root/'copy.sqlite3'
        target=sqlite3.connect(copy)
        try:self.db.backup(target)
        finally:target.close()
        self.record_db.execute('INSERT INTO forecasts VALUES (?,?,?,?,?,1)',('EURUSD',str(copy),str(copy),MINUTE,MINUTE+60));self.record_db.commit()
        result=self.build()
        self.assertEqual(result['planned_targets'],2)
        self.assertEqual(result['common_targets'],1)
        self.assertEqual(result['status_counts']['DUPLICATE_SELECTED_TARGET'],1)
        self.assertTrue(result['selection_reconciles'])

    def test_source_and_records_are_readonly_and_input_hash_recorded(self):
        self.quotes()
        source_before=self.source.read_bytes();records_before=self.records.read_bytes()
        result=self.build()
        self.assertEqual(self.source.read_bytes(),source_before)
        self.assertEqual(self.records.read_bytes(),records_before)
        self.assertEqual(result['records_sha256'],hashlib.sha256(records_before).hexdigest())
        self.assertIn('selected_quote_sha256',result['source_audits'][0])
        self.assertFalse(result['source_audits'][0]['source_changed_during_read'])
        json.dumps(result,allow_nan=False)

    def test_sequential_temp_cache_has_covering_index_and_never_mutates_main(self):
        self.quotes();before=self.source.read_bytes()
        reader=sqlite3.connect(self.source.as_uri()+'?mode=ro',uri=True);self.addCleanup(reader.close)
        prepared=prepare_quote_cache(reader,TARGET-605,TARGET+65,self.as_of,['EURUSD'])
        self.assertTrue(any('SCAN' in row and 'quotes' in row for row in prepared['main_scan_plan']))
        self.assertTrue(any('COVERING INDEX' in row for row in prepared['lookup_plan']))
        self.assertEqual(prepared['query_only_after'],1)
        self.assertEqual(self.source.read_bytes(),before)
        reader.execute('PRAGMA query_only=OFF')
        with self.assertRaises(sqlite3.OperationalError):
            reader.execute("INSERT INTO main.quotes VALUES ('EURUSD',1,1,'stream',1)")
        with self.assertRaises(sqlite3.OperationalError):
            reader.execute('CREATE INDEX main.unsafe_index ON quotes(ts)')
        self.assertEqual(self.source.read_bytes(),before)

    def test_temp_cache_does_not_copy_future_timestamps(self):
        self.quotes();self.db.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',('EURUSD',self.as_of+1,123,'stream',self.as_of+1));self.db.commit()
        reader=sqlite3.connect(self.source.as_uri()+'?mode=ro',uri=True);self.addCleanup(reader.close)
        prepare_quote_cache(reader,TARGET-605,self.as_of+100,self.as_of,['EURUSD'])
        self.assertLessEqual(reader.execute('SELECT MAX(ts) FROM temp.audit_quotes').fetchone()[0],self.as_of)

    def test_invalid_grid_controls_rejected(self):
        for value in (0,-1,True,1.5):
            with self.subTest(value=value),self.assertRaises(ValueError):
                plan_targets([],self.as_of,max_per_group=value)
        with self.assertRaises(ValueError):plan_targets([],float('nan'))


if __name__=='__main__':unittest.main()
