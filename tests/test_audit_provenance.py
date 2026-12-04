"""Provenance reads reports/source artifacts only, never quote databases."""
from datetime import datetime
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from signaldesk.audit_provenance import (
    build_provenance,cluster_uncertainty,inspect_release,main,method_hashes,record_cohort,render_report,wilson,
)


ASOF='2026-11-28T12:08:42.766761+00:00'


class AuditProvenanceTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name);self.project=self.root/'project';self.releases=self.root/'releases'
        (self.project/'signaldesk').mkdir(parents=True);self.releases.mkdir()
        self.night=b'class Research:\n    def signal(self):\n        return 1\n'
        (self.project/'signaldesk/night.py').write_bytes(self.night)
        self.audit=self.root/'audit.json'
        self.audit.write_text(json.dumps(dict(at_utc=ASOF,window_seconds=604800,prediction_limit_per_dataset=1000000,
            verified_unique=dict(n=22082,wins=10994,win_rate=10994/22082,historical_payouts_available=False),
            by_day_msk={'2026-11-24':{'n':673},'2026-11-25':{'n':14682},'2026-11-26':{'n':6727}},
            by_asset={'EURUSD':{},'#AAPL':{}},datasets=[],truncated=False,
            unique_order_count=118,recorded_closed_order_profit=178.6,recorded_order_states={'CLOSED':117,'UNKNOWN':1})),encoding='utf-8')

    def test_wilson_two_and_one_sided_bounds_distinguished(self):
        two=wilson(10994,22082);one=wilson(10994,22082,quantile=.95)
        self.assertAlmostEqual(two['point'],.49787156960420254)
        self.assertAlmostEqual(two['lower'],.4912778146496871)
        self.assertAlmostEqual(two['upper'],.5044660649677021)
        self.assertAlmostEqual(one['upper'],.503405936948861)
        self.assertGreater(two['upper'],one['upper'])

    def test_invalid_counts_and_empty_sample(self):
        for args in ((-1,2),(3,2),(True,3),(1,-1),(1,2.0)):
            with self.subTest(args=args),self.assertRaises(ValueError):wilson(*args)
        self.assertIsNone(wilson(0,0)['upper'])

    def test_cluster_bootstrap_preserves_perfect_within_cluster_dependence(self):
        counts=[(100,0)]*50+[(100,100)]*50
        result=cluster_uncertainty(counts,replicates=2000,seed=7)
        iid=wilson(5000,10000)
        self.assertEqual(result,cluster_uncertainty(counts,replicates=2000,seed=7))
        self.assertGreater(result['upper']-result['lower'],5*(iid['upper']-iid['lower']))
        self.assertEqual(result['n'],10000)
        self.assertEqual(result['point'],.5)

    def test_three_days_do_not_produce_a_spurious_cluster_interval(self):
        result=cluster_uncertainty([(673,358),(14682,7250),(6727,3386)])
        self.assertEqual(result['status'],'too_few_clusters')
        self.assertIsNone(result['upper'])

    def test_release_hashes_and_manifest_do_not_read_private_archive_members(self):
        path=self.releases/'release.zip';checksum=hashlib.sha256(self.night).hexdigest()
        with zipfile.ZipFile(path,'w') as z:
            z.writestr('SignalDesk_PC/signaldesk/night.py',self.night)
            z.writestr('SignalDesk_PC/MANIFEST.sha256',checksum+'  signaldesk/night.py\n')
            z.writestr('SignalDesk_PC/BUILD_INFO.json',json.dumps(dict(version='2.6',built_at_utc=ASOF)))
            z.writestr('user/private.sqlite3',b'DO_NOT_READ')
        read_names=[];original=zipfile.ZipFile.read
        def track(archive,name,*args,**kwargs):
            read_names.append(name)
            return original(archive,name,*args,**kwargs)
        with patch.object(zipfile.ZipFile,'read',new=track):
            result=inspect_release(path,{'signaldesk/night.py':checksum})
        self.assertNotIn('user/private.sqlite3',read_names)
        row=result['critical']['signaldesk/night.py']
        self.assertTrue(row['all_variants_match_working'])
        self.assertTrue(row['variants'][0]['manifest_matches'])
        self.assertFalse(result['historical_execution_proven'])

    def test_ast_fingerprint_is_not_claimed_as_historical_execution(self):
        same=b'class Research:\n  # comment\n  def signal(self):\n    return 1\n'
        self.assertEqual(method_hashes(self.night),method_hashes(same))
        self.assertNotEqual(method_hashes(self.night),method_hashes(self.night.replace(b'return 1',b'return 2')))

    def records(self,*,as_of=ASOF,n=20,future=False):
        path=self.root/'records.sqlite3';db=sqlite3.connect(path)
        try:
            db.executescript('CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT);CREATE TABLE forecasts(asset,model,model_version,created,verified_outcome,independent_verified);')
            db.execute('INSERT INTO metadata VALUES (?,?)',('original_at_utc',json.dumps(as_of)))
            cutoff=datetime.fromisoformat(ASOF).timestamp()
            for index in range(n):
                created=cutoff-index*60-1 if not future else cutoff+60
                db.execute('INSERT INTO forecasts VALUES (?,?,?,?,?,1)',('EURUSD','sma3_10_frozen',None,created,'WIN' if index%2 else 'LOSS'))
            db.commit()
        finally:db.close()
        return path

    def test_derived_records_metadata_counts_versions_and_readonly_hash(self):
        path=self.records();before=path.read_bytes()
        result=record_cohort(path,{'n':20,'wins':10},ASOF,604800)
        self.assertTrue(result['matches_original_verified_totals'])
        self.assertTrue(result['matches_original_as_of'])
        self.assertEqual(result['models'],[dict(model='sma3_10_frozen',model_version=None,n=20)])
        self.assertEqual(result['markets'],{'currency_regular':20})
        self.assertFalse(result['exact_original_keyset_hash_recorded'])
        self.assertEqual(path.read_bytes(),before)

    def test_different_totals_or_asof_never_attributed_to_original_cohort(self):
        path=self.records(as_of='2026-11-28T12:09:42+00:00')
        result=record_cohort(path,{'n':20,'wins':10},ASOF,604800)
        self.assertFalse(result['matches_original_as_of'])
        self.assertEqual(result['uncertainty']['status'],'cohort_mismatch_no_interval_attribution')

    def test_future_derived_records_do_not_supply_a_valid_historical_interval(self):
        path=self.records(future=True)
        result=record_cohort(path,{'n':20,'wins':10},ASOF,604800)
        self.assertEqual(result['invalid_rows'],20)
        self.assertFalse(result['matches_original_verified_totals'])

    def test_existing_report_source_hash_and_payoff_scenarios_are_distinct(self):
        before=self.audit.read_bytes()
        result=build_provenance(self.audit,self.project,self.releases)
        self.assertEqual(result['original_audit']['sha256'],hashlib.sha256(before).hexdigest())
        self.assertEqual(result['exact_historical_generator_build'],'NOT_IDENTIFIABLE_FROM_AVAILABLE_METADATA')
        self.assertFalse(result['current_snapshot']['git_history_available'])
        payoff=result['statistics']['payoff_comparison']
        self.assertEqual(payoff['equal_plus_minus_1R_break_even'],.5)
        self.assertAlmostEqual(payoff['payout_92_break_even'],1/1.92)
        self.assertAlmostEqual(payoff['expected_net_R_at_constant_92'],-.044086586359931124)
        self.assertFalse(payoff['historical_profit_computed'])
        rendered=render_report(result)
        self.assertIn('не фактическая прибыль',rendered)
        self.assertIn('178.6',rendered)
        self.assertIn('не следует',rendered)
        self.assertEqual(self.audit.read_bytes(),before)

    def test_output_cannot_replace_input_audit(self):
        renamed=self.root/'provenance.json';renamed.write_bytes(self.audit.read_bytes());before=renamed.read_bytes()
        with self.assertRaises(ValueError):
            main(['--audit',str(renamed),'--project',str(self.project),'--releases',str(self.releases),'--output',str(self.root)])
        self.assertEqual(renamed.read_bytes(),before)


if __name__=='__main__':unittest.main()
