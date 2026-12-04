"""Scoring delta over tiny frozen evidence exports; no original quotes are read."""
from datetime import datetime
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from signaldesk.scorer_replay_delta import build_causal_delta,causal_evidence


class ReplayDeltaTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'records.sqlite3'
        self.db=sqlite3.connect(self.path);self.addCleanup(self.db.close)
        self.cutoff=datetime.fromisoformat('2026-11-28T00:00:00+00:00').timestamp()
        self.due=self.cutoff-1000
        self.db.executescript('''CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT);
            CREATE TABLE forecasts(key_id TEXT PRIMARY KEY,asset TEXT,created REAL,due REAL,
                verified_outcome TEXT,independent_verified INTEGER);
            CREATE TABLE occurrences(key_id TEXT,verified_outcome TEXT,evidence_json TEXT,independent_verified INTEGER);''')
        metadata=dict(original_at_utc='2026-11-28T00:00:00+00:00',all_expected_totals_match=True,
                      expected_totals={'verified':3},original_audit_sha256='legacy-audit',run_code_sha256={'model_validation':'legacy-code'})
        self.db.executemany('INSERT INTO metadata VALUES (?,?)',[(k,json.dumps(v)) for k,v in metadata.items()])
        for key,outcome,verified in (('a','WIN',1),('b','LOSS',1),('c','WIN',1),('new-unverified','WIN',0)):
            self.db.execute('INSERT INTO forecasts VALUES (?,\'EURUSD\',?,?,?,?)',
                            (key,self.due-60,self.due,outcome,verified))
        self.add('a','WIN',self.due+1,self.due+.5)  # Bad selected copy must not erase a valid duplicate.
        self.add('a','WIN',self.due+1,self.due+1.1)
        self.add('b','LOSS',self.due+1,self.due+.5)
        self.db.execute('INSERT INTO occurrences VALUES (\'c\',\'WIN\',\'{}\',1)')
        self.add('new-unverified','WIN',self.due+1,self.due+1.1)
        self.db.commit()

    def add(self,key,outcome,stamp,received,**extra):
        evidence=dict(settlement_ts=stamp,settlement_received=received,**extra)
        self.db.execute('INSERT INTO occurrences VALUES (?,?,?,1)',(key,outcome,json.dumps(evidence)))

    def test_any_matching_verified_copy_preserves_key_without_admitting_new_keys(self):
        report=build_causal_delta(self.path)
        self.assertEqual(report['original_unique_verified'],{'n':3,'wins':2,'losses':1,'win_rate':2/3})
        self.assertEqual(report['causal_unique_verified'],{'n':1,'wins':1,'losses':0,'win_rate':1})
        self.assertEqual(report['removed_due_to_causal_clock'],1)
        self.assertEqual(report['removed_keys'][0]['key_id'],'b')
        self.assertEqual(report['unresolved_evidence'],1)
        self.assertEqual(report['unresolved_keys'][0]['key_id'],'c')
        self.assertEqual(report['new_keys_admitted'],0)
        self.assertTrue(report['partition_reconciles'])

    def test_delta_is_read_only_and_hashes_the_frozen_export_and_preserves_provenance(self):
        before=self.path.read_bytes();stamp=self.path.stat().st_mtime_ns
        report=build_causal_delta(self.path)
        self.assertEqual(self.path.read_bytes(),before)
        self.assertEqual(self.path.stat().st_mtime_ns,stamp)
        self.assertEqual(report['coverage_sha256'],hashlib.sha256(before).hexdigest())
        self.assertEqual(report['original_audit_sha256'],'legacy-audit')
        self.assertEqual(report['legacy_run_code_sha256'],{'model_validation':'legacy-code'})
        self.assertIsNone(report['profit_metrics'])

    def test_clock_boundary_is_causal_and_later_price_evidence_cannot_replace_first_point(self):
        self.assertEqual(causal_evidence({'settlement_ts':self.due+1,'settlement_received':self.due+5},self.due,self.cutoff)[0],'PASS')
        self.assertEqual(causal_evidence({'settlement_ts':self.due+5,'settlement_received':self.due+5},self.due,self.cutoff)[0],'PASS')
        self.assertEqual(causal_evidence({'settlement_ts':self.due+1,'settlement_received':self.due+5.1},self.due,self.cutoff)[0],'EXCLUDED')
        evidence=dict(settlement_ts=self.due+1,settlement_received=self.due+.5,
                      price_settlement_ts=self.due+2,price_settlement_received=self.due+2)
        self.assertEqual(causal_evidence(evidence,self.due,self.cutoff),('EXCLUDED','SETTLEMENT_RECEIVED_BEFORE_QUOTE'))

    def test_missing_nonfinite_or_unavailable_evidence_is_unknown_not_a_confirmed_win(self):
        for evidence in ({},{'settlement_ts':self.due+1,'settlement_received':None},
                         {'settlement_ts':float('nan'),'settlement_received':self.due+1}):
            with self.subTest(evidence=evidence):
                self.assertEqual(causal_evidence(evidence,self.due,self.cutoff)[0],'UNKNOWN')

    def test_cutoff_blocks_quotes_or_receipts_unknown_at_original_audit_time(self):
        cutoff=self.due+2
        self.assertEqual(causal_evidence({'settlement_ts':self.due+3,'settlement_received':self.due+3},self.due,cutoff)[0],'EXCLUDED')
        self.assertEqual(causal_evidence({'settlement_ts':self.due+1,'settlement_received':self.due+3},self.due,cutoff)[0],'EXCLUDED')

    def test_unreconciled_or_unfinished_export_cannot_be_presented_as_a_completed_delta(self):
        with self.assertRaises(ValueError):build_causal_delta(self.path.with_suffix('.sqlite3.tmp'))
        self.db.execute('UPDATE metadata SET value=\'false\' WHERE key=\'all_expected_totals_match\'');self.db.commit()
        with self.assertRaises(ValueError):build_causal_delta(self.path)

    def add_price_population(self):
        self.db.execute('ALTER TABLE forecasts ADD COLUMN label_independent_verified INTEGER DEFAULT 0')
        self.db.execute('ALTER TABLE forecasts ADD COLUMN price_verified_outcome TEXT')
        self.db.execute("UPDATE forecasts SET label_independent_verified=1,price_verified_outcome=verified_outcome")
        self.db.execute("UPDATE forecasts SET price_verified_outcome='TIE' WHERE key_id='new-unverified'")
        self.db.execute("INSERT INTO metadata VALUES ('price_label_independently_verified_count','4')")
        entries=self.db.execute('SELECT rowid,key_id,evidence_json FROM occurrences').fetchall()
        for rowid,key,packed in entries:
            evidence=json.loads(packed)
            evidence.update(label_independent_verified=True,price_verified_outcome='TIE' if key=='new-unverified' else
                'LOSS' if key=='b' else 'WIN',price_settlement_ts=evidence.get('settlement_ts'),
                price_settlement_received=evidence.get('settlement_received'))
            self.db.execute('UPDATE occurrences SET evidence_json=? WHERE rowid=?',(json.dumps(evidence),rowid))
        self.db.commit()

    def test_price_label_delta_has_separate_population_and_preserves_causal_ties(self):
        self.add_price_population()
        report=build_causal_delta(self.path)
        price=report['price_label_delta']
        self.assertTrue(price['available'])
        self.assertEqual((price['original_unique_verified']['n'],price['original_unique_verified']['ties']),(4,1))
        self.assertEqual((price['causal_unique_verified']['n'],price['causal_unique_verified']['wins'],
                          price['causal_unique_verified']['ties']),(2,1,1))
        self.assertEqual(price['causal_unique_verified']['directional_n'],1)
        self.assertEqual([row['key_id'] for row in price['removed_keys']],['b'])
        self.assertEqual([row['key_id'] for row in price['unresolved_keys']],['c'])
        self.assertEqual(price['new_keys_admitted'],0)
        self.assertTrue(price['partition_reconciles'])
        self.assertEqual(report['causal_unique_verified']['n'],1)

    def test_price_only_copy_cannot_rescue_the_strict_formation_cohort(self):
        self.add_price_population()
        for rowid,packed in self.db.execute("SELECT rowid,evidence_json FROM occurrences WHERE key_id='a'").fetchall():
            evidence=json.loads(packed);evidence['settlement_received']=self.due+.5
            evidence['price_settlement_received']=self.due+.5
            self.db.execute('UPDATE occurrences SET evidence_json=? WHERE rowid=?',(json.dumps(evidence),rowid))
        evidence=dict(label_independent_verified=True,price_verified_outcome='WIN',
                      price_settlement_ts=self.due+1,price_settlement_received=self.due+1.1)
        self.db.execute("INSERT INTO occurrences VALUES ('a','WIN',?,0)",(json.dumps(evidence),));self.db.commit()
        report=build_causal_delta(self.path)
        self.assertEqual(report['causal_unique_verified']['n'],0)
        self.assertEqual(report['price_label_delta']['causal_unique_verified']['n'],2)


if __name__=='__main__':unittest.main()
