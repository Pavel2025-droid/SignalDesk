import hashlib
from contextlib import closing
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile
import unittest
import zipfile

from signaldesk import label_coverage as coverage
from signaldesk import model_validation as mv
from signaldesk import project_audit
from tests.test_model_validation import SCHEMA,add_prediction


class LabelCoverageTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);self.source=self.root/'analysis.sqlite3'
        self.db=sqlite3.connect(self.source);self.db.executescript(SCHEMA)
        self.addCleanup(self.db.close);self.base=1800000000

    def export(self,paths=None,now=None):
        self.db.commit()
        report=project_audit.audit_paths(paths or [self.source],now=now or self.base+10000,max_predictions_per_dataset=1000000)
        audit_file=self.root/'audit.json';audit_file.write_text(json.dumps(report),encoding='utf-8')
        result=coverage.build_label_coverage(audit_file,self.root/'coverage')
        with closing(sqlite3.connect(self.root/'coverage'/'records.sqlite3')) as db:
            db.row_factory=sqlite3.Row
            forecasts=[dict(row) for row in db.execute('SELECT * FROM forecasts ORDER BY created')]
            occurrences=[dict(row) for row in db.execute('SELECT * FROM occurrences ORDER BY occurrence_id')]
        return result,forecasts,occurrences

    def test_price_label_is_not_confused_with_full_model_history_verification(self):
        created=add_prediction(self.db)
        self.db.execute("UPDATE quotes SET kind='history' WHERE ts<?",(created,))
        result,rows,_=self.export()
        self.assertEqual(result['independent_verified_count'],0)
        self.assertEqual(result['stored_directional_label_count'],1)
        self.assertEqual(result['price_label_independently_verified_count'],1)
        self.assertEqual(rows[0]['primary_reason'],'history_only_unverifiable')
        self.assertEqual(rows[0]['verification_reason'],'INCOMPLETE_STREAM_HISTORY')
        self.assertEqual(rows[0]['label_verification_reason'],'PRICE_VERIFIED_LABEL')
        self.assertEqual(rows[0]['price_verified_outcome'],'WIN')
        self.assertTrue(result['all_expected_totals_match'])

    def test_exact_occurrence_keys_prevent_same_timestamp_different_assets_joining(self):
        created=add_prediction(self.db,asset='ONE')
        add_prediction(self.db,asset='TWO')
        self.db.execute("UPDATE predictions SET outcome='LOSS' WHERE asset='TWO'")
        result,rows,_=self.export()
        keyed={r['asset']:r for r in rows}
        self.assertEqual(keyed['ONE']['primary_reason'],'valid_verified')
        self.assertEqual(keyed['TWO']['primary_reason'],'outcome_integrity')
        self.assertEqual(keyed['TWO']['label_verification_reason'],'STORED_OUTCOME_MISMATCH')
        self.assertEqual(result['unique_count'],2)
        self.assertNotEqual(keyed['ONE']['key_id'],keyed['TWO']['key_id'])

    def test_future_void_and_past_pending_are_distinct_and_total_is_exhaustive(self):
        first=add_prediction(self.db,0);second=add_prediction(self.db,1);third=add_prediction(self.db,2)
        self.db.execute("UPDATE predictions SET status='VOID',outcome='MISSING_QUOTE' WHERE created=?",(first,))
        self.db.execute("UPDATE predictions SET status='PENDING',outcome=NULL WHERE created IN (?,?)",(second,third))
        result,rows,_=self.export(now=third+30)
        self.assertEqual([r['primary_reason'] for r in rows],['timeout_void','unverifiable','not_yet_due'])
        self.assertEqual(result['stored_null_or_empty_outcome_count'],2)
        self.assertEqual(sum(result['primary_reason_counts'].values()),3)
        self.assertEqual(result['not_independently_verified_count'],3)

    def test_duplicate_raw_first_state_is_retained_while_verified_closed_copy_is_used(self):
        add_prediction(self.db);self.db.commit()
        closed=self.root/'closed.sqlite3';shutil.copy2(self.source,closed)
        self.db.execute("UPDATE predictions SET status='PENDING',outcome=NULL");self.db.commit()
        result,rows,occurrences=self.export([self.source,closed])
        row=rows[0]
        self.assertEqual((row['stored_status'],row['stored_outcome']),('PENDING',None))
        self.assertEqual(row['independent_verified'],1)
        self.assertEqual(row['verified_outcome'],'WIN')
        self.assertEqual(row['verified_source'],str(closed))
        self.assertEqual(row['occurrence_count'],2)
        self.assertEqual([r['is_duplicate'] for r in occurrences],[0,1])
        self.assertEqual(result['duplicate_occurrence_count'],1)
        self.assertEqual(result['stored_directional_label_count'],0)
        self.assertEqual(row['any_copy_directional_label_present'],1)

    def test_verified_copy_conflict_excludes_the_unique_forecast(self):
        created=add_prediction(self.db);self.db.commit()
        copied=self.root/'conflict.sqlite3';shutil.copy2(self.source,copied)
        with closing(sqlite3.connect(copied)) as db,db:
            db.execute("UPDATE quotes SET price=1.9 WHERE ts=?",(created+61,))
            db.execute("UPDATE predictions SET outcome='LOSS',exit=1.9")
        result,rows,_=self.export([self.source,copied])
        self.assertEqual(rows[0]['primary_reason'],'outcome_integrity')
        self.assertEqual(rows[0]['verification_reason'],'VERIFIED_COPY_CONFLICT')
        self.assertEqual(rows[0]['independent_verified'],0)
        self.assertEqual(rows[0]['label_independent_verified'],0)
        self.assertEqual(result['reconstructed_totals']['verified_outcome_copy_conflicts'],1)
        self.assertTrue(result['all_expected_totals_match'])

    def test_price_outcome_conditional_on_unproved_entry_is_not_independent_label(self):
        created=add_prediction(self.db)
        self.db.execute('DELETE FROM quotes WHERE ts=?',(created,))
        result,rows,_=self.export()
        self.assertEqual(rows[0]['label_independent_verified'],0)
        self.assertEqual(rows[0]['conditional_outcome_on_stored_entry'],'WIN')
        self.assertIsNone(rows[0]['price_verified_outcome'])
        self.assertEqual(rows[0]['price_evidence_strength'],'exit_stream_only_conditional_on_stored_entry')
        self.assertEqual(rows[0]['stored_outcome'],'WIN')

    def test_first_late_settlement_is_not_replaced_by_later_timely_quote(self):
        created=add_prediction(self.db)
        self.db.execute('UPDATE quotes SET received=? WHERE ts=?',(created+66,created+61))
        self.db.execute('INSERT INTO quotes VALUES (?,?,?,?,?)',('EURUSD',created+62,2.2,'stream',created+62))
        _,rows,_=self.export()
        self.assertEqual(rows[0]['label_verification_reason'],'SETTLEMENT_NOT_KNOWN_STREAM')
        self.assertIsNone(rows[0]['conditional_outcome_on_stored_entry'])

    def test_features_use_only_previous_complete_bars(self):
        created=add_prediction(self.db)
        _,rows,_=self.export()
        row=rows[0]
        self.assertEqual(row['prior_bar_start'],created//60*60-60)
        self.assertEqual(row['prior_bar_complete'],1)
        self.assertIsNone(row['prior_candle_direction'])
        self.assertEqual(len(json.loads(row['formation_closes_10_json'])),10)
        self.assertTrue(0<=row['regime_efficiency']<=1)

    def test_source_archive_and_database_are_unchanged_and_cutoff_is_original(self):
        add_prediction(self.db);self.db.commit()
        archive=self.root/'snapshot.zip'
        with zipfile.ZipFile(archive,'w') as z:z.write(self.source,'session/analysis.sqlite3')
        before=[hashlib.sha256(p.read_bytes()).digest() for p in (self.source,archive)]
        result,rows,_=self.export([self.source,archive],now=self.base+100)
        after=[hashlib.sha256(p.read_bytes()).digest() for p in (self.source,archive)]
        self.assertEqual(before,after)
        self.assertEqual(result['original_at_utc'],'2027-01-15T08:01:40+00:00')
        self.assertFalse(result['bit_exact_historical_snapshot_claim'])
        self.assertEqual(result['occurrence_count'],2)
        self.assertEqual(len(list(coverage.iter_verified_records(self.root/'coverage'/'records.sqlite3'))),1)

    def test_no_symbol_alias_is_invented_and_numeric_key_types_agree(self):
        row=dict(asset=' EURUSD',model=mv.MODEL,created=1,due=61,entry_ts=1,entry=2,direction='call',status='CLOSED',outcome='WIN')
        reason,_=coverage.classify_reason(row,'ENTRY_NOT_KNOWN_STREAM',100,{'stream_quote_count_in_loaded_range':0,'candidate_asset_key':'EURUSD'})
        self.assertEqual(reason,'quote_missing')
        self.assertEqual(coverage.key_id(row),coverage.key_id(dict(row,created=1.0,entry=2.0)))
        self.assertNotEqual(coverage.key_id(row),coverage.key_id(dict(row,asset='EURUSD')))


if __name__=='__main__':unittest.main()
