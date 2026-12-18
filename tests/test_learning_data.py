"""Incremental learner samples: synthetic source SQLite only, no network."""
from pathlib import Path
import shutil
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from signaldesk import learning_data as data, model_validation as mv
from test_sensitivity import SCHEMA, BASE, RISING, add_signal


class LearningDataTests(unittest.TestCase):
    def setUp(self):
        temporary=tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path=Path(temporary.name)/'source.sqlite3'
        self.source=sqlite3.connect(self.path)
        self.addCleanup(self.source.close)
        self.source.executescript(SCHEMA)
        mv.register_protocol(self.source,BASE-1000)
        self.source.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)',('EURUSD',BASE-1000,92,1,1))
        self.source.commit()
        self.state=sqlite3.connect(':memory:')
        self.addCleanup(self.state.close)

    def signal(self,index=0,**options):
        add_signal(self.source,index,RISING,'call',**options)
        self.source.commit()

    def collect(self,now=BASE+100,**options):
        return data.collect(self.path,self.state,now,**options)

    def test_keyset_resume_is_exact_and_source_never_changes(self):
        for i in range(3):self.signal(i)
        before=self.path.read_bytes()
        a=self.collect(BASE+5000,batch_size=2)
        self.assertEqual((a['accepted'],a['cursor_id'],a['total_valid']),(2,2,2))
        b=self.collect(BASE+5001,batch_size=2)
        self.assertEqual((b['accepted'],b['cursor_id'],b['total_valid']),(1,3,3))
        c=self.collect(BASE+5002)
        self.assertEqual((c['processed'],c['total_valid']),(0,3))
        samples=data.load_samples(self.state)
        self.assertEqual([r['id'] for r in samples],[1,2,3])
        self.assertTrue(all(len(r['x'])==6 and len(r['proof_sha256'])==64 for r in samples))
        self.assertEqual(self.path.read_bytes(),before)

    def test_bootstrap_scope_is_id_bounded_not_full_archive(self):
        for i in range(4):self.signal(i)
        r=self.collect(BASE+10000,bootstrap_rows=2)
        self.assertEqual((r['bootstrap_start_id'],r['accepted']),(2,2))
        self.assertFalse(r['full_archive_audit'])
        self.assertEqual([s['id'] for s in data.load_samples(self.state)],[3,4])

    def test_features_use_formation_only_and_include_wins_and_losses(self):
        self.signal(0,exit_price=1.05)
        self.signal(1,exit_price=.95)
        self.collect(BASE+2000)
        a,b=data.load_samples(self.state)
        self.assertEqual([a['y'],b['y']],[1,0])
        self.assertEqual(a['x'],b['x'])
        self.assertEqual((a['payout'],b['payout']),(92,92))

    def test_unknown_labels_and_missing_entry_have_one_explicit_reason(self):
        self.signal(0)
        self.signal(1)
        self.source.execute('DELETE FROM quotes WHERE ts=?',(BASE,))
        self.source.execute("UPDATE predictions SET status='VOID',outcome=NULL WHERE id=2")
        self.source.commit()
        r=self.collect(BASE+2000)
        self.assertEqual((r['processed'],r['accepted'],r['total_excluded']),(2,0,2))
        self.assertEqual(r['excluded'],{'ENTRY_NOT_KNOWN_STREAM':1,'NOT_CLOSED':1})
        self.assertEqual(self.state.execute('SELECT COUNT(*) FROM learning_exclusions').fetchone()[0],2)

    def test_future_receipt_cannot_be_a_known_entry(self):
        self.signal()
        self.source.execute('UPDATE quotes SET received=? WHERE ts=?',(BASE+1,BASE))
        self.source.commit()
        r=self.collect()
        self.assertEqual(r['excluded'],{'ENTRY_NOT_KNOWN_STREAM':1})

    def test_future_received_prior_close_cannot_be_a_feature(self):
        self.signal()
        self.source.execute('UPDATE quotes SET received=? WHERE ts=?',(BASE+2,BASE-1))
        self.source.commit()
        r=self.collect()
        self.assertEqual(r['excluded'],{'INCOMPLETE_STREAM_HISTORY':1})

    def test_pre_registration_and_unregistered_version_do_not_enter_dataset(self):
        self.signal(0);self.signal(1)
        self.source.execute('UPDATE model_protocols SET validation_start=?',(BASE+1,))
        self.source.execute("UPDATE predictions SET model_version='unregistered' WHERE id=2")
        self.source.commit()
        r=self.collect(BASE+2000)
        self.assertEqual(r['excluded'],{'PRE_REGISTRATION':1,'MODEL_OR_VERSION_UNREGISTERED':1})

    def test_source_time_rewind_is_rejected(self):
        self.signal();self.collect()
        with self.assertRaisesRegex(ValueError,'REWOUND'):self.collect(BASE+99)

    def test_bad_first_settlement_is_not_replaced_with_next_favourable_tick(self):
        self.signal(extra=((62,1.10),))
        self.source.execute('UPDATE quotes SET price=0 WHERE ts=?',(BASE+61,))
        self.source.commit()
        self.assertEqual(self.collect()['excluded'],{'INVALID_FIRST_SETTLEMENT':1})

    def test_late_first_exit_receipt_cannot_label(self):
        self.signal()
        self.source.execute('UPDATE quotes SET received=? WHERE ts=?',(BASE+66,BASE+61))
        self.source.commit()
        self.assertEqual(self.collect()['excluded'],{'INVALID_FIRST_SETTLEMENT':1})

    def test_stored_label_must_agree_with_quote_replay(self):
        self.signal()
        self.source.execute("UPDATE predictions SET outcome='LOSS'")
        self.source.commit()
        self.assertEqual(self.collect()['excluded'],{'STORED_OUTCOME_MISMATCH':1})

    def test_tie_is_explicitly_excluded_not_trained_as_loss(self):
        self.signal(exit_price=1)
        self.source.execute("UPDATE predictions SET outcome='TIE'")
        self.source.commit()
        self.assertEqual(self.collect()['excluded'],{'TIE_EXCLUDED':1})

    def test_pending_waits_without_advancing_then_accepts_confirmed_close(self):
        self.signal()
        self.source.execute("UPDATE predictions SET status='PENDING',outcome=NULL")
        self.source.commit()
        for now in (BASE+63,BASE+100):
            r=self.collect(now)
            self.assertEqual((r['cursor_id'],r['processed'],r['pending_id']),(0,0,1))
        self.source.execute("UPDATE predictions SET status='CLOSED',outcome='WIN'")
        self.source.commit()
        self.assertEqual(self.collect(BASE+101)['accepted'],1)

    def test_pending_timeout_and_future_invalid_row_do_not_block_forever(self):
        self.signal()
        self.signal(1)
        self.source.execute("UPDATE predictions SET status='PENDING',outcome=NULL WHERE id=1")
        self.source.commit()
        r=self.collect(BASE+361)
        self.assertEqual(r['excluded'],{'PENDING_AFTER_TIMEOUT':1,'CREATION_IN_FUTURE':1})
        self.assertEqual(r['cursor_id'],2)

    def test_payout_unknown_invalid_newer_and_unavailable_are_not_carried(self):
        for change,reason in (("DELETE FROM asset_payout_events",'PAYOUT_UNKNOWN'),
                ("INSERT INTO asset_payout_events VALUES ('EURUSD',%d,0,1,1)"%(BASE-1),'PAYOUT_UNKNOWN'),
                ("INSERT INTO asset_payout_events VALUES ('EURUSD',%d,92,0,1)"%(BASE-1),'ASSET_UNAVAILABLE_AT_FORMATION')):
            with self.subTest(change=change):
                self.source.execute('DELETE FROM predictions')
                self.source.execute('DELETE FROM quotes')
                self.source.execute('DELETE FROM asset_payout_events')
                self.source.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)',('EURUSD',BASE-1000,92,1,1))
                self.signal()
                self.source.execute(change)
                self.source.commit()
                state=sqlite3.connect(':memory:')
                try:r=data.collect(self.path,state,BASE+100)
                finally:state.close()
                self.assertEqual(r['excluded'],{reason:1})

    def test_future_payout_and_conflicting_same_timestamp_do_not_become_known(self):
        self.signal()
        self.source.execute('DELETE FROM asset_payout_events')
        self.source.execute('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)',('EURUSD',BASE+1,99,1,1))
        self.source.commit()
        self.assertEqual(self.collect()['excluded'],{'PAYOUT_UNKNOWN':1})
        self.state.close();self.state=sqlite3.connect(':memory:')
        self.addCleanup(self.state.close)
        self.source.executemany('INSERT INTO asset_payout_events VALUES (?,?,?,?,?)',
            [('EURUSD',BASE-1,92,1,1),('EURUSD',BASE-1,80,1,1)])
        self.source.commit()
        self.assertEqual(self.collect()['excluded'],{'PAYOUT_CONFLICT':1})

    def test_protocol_and_source_replacement_require_new_dataset(self):
        self.signal()
        self.collect()
        self.source.execute("UPDATE model_protocols SET parameters_hash='other'")
        self.source.commit()
        with self.assertRaisesRegex(ValueError,'PROTOCOL'):self.collect(BASE+101)
        self.source.execute('UPDATE model_protocols SET parameters_hash=?',(mv.PARAMETERS_HASH,))
        self.source.commit()
        other=self.path.with_name('other.sqlite3')
        shutil.copyfile(self.path,other)
        with self.assertRaisesRegex(ValueError,'SOURCE_CHANGED'):
            data.collect(other,self.state,BASE+101)

    def test_rewritten_consumed_anchor_is_rejected(self):
        self.signal();self.collect()
        self.source.execute("UPDATE predictions SET outcome='LOSS'")
        self.source.commit()
        with self.assertRaisesRegex(ValueError,'ANCHOR_CHANGED'):self.collect(BASE+101)

    def test_late_pending_settlement_does_not_break_incremental_collection(self):
        self.signal()
        self.source.execute("UPDATE predictions SET status='PENDING',outcome=NULL")
        self.source.commit()
        r=self.collect(BASE+361)
        self.assertEqual(r['excluded'],{'PENDING_AFTER_TIMEOUT':1})
        self.source.execute("UPDATE predictions SET status='CLOSED',outcome='WIN'")
        self.source.commit()
        r=self.collect(BASE+362)
        self.assertEqual(r['total_excluded'],1)
        self.assertEqual(r['processed'],0)
        self.assertEqual(r['total_valid'],0)  # No fabricated/relabelled old sample.

    def test_quote_bound_produces_exclusion_not_partial_positive_sample(self):
        self.signal()
        with patch.object(data,'MAX_QUOTES_PER_EXAMPLE',1):r=self.collect()
        self.assertEqual((r['accepted'],r['excluded']),(0,{'QUOTE_WINDOW_LIMIT':1}))

    def test_cancelled_batch_does_not_checkpoint_partial_examples(self):
        self.signal();self.signal(1)
        calls=[0]
        def stop():
            calls[0]+=1
            if calls[0]>=6:raise TimeoutError('synthetic budget')
        with self.assertRaises((TimeoutError,sqlite3.Error)):
            self.collect(BASE+2000,check=stop)
        self.assertEqual(self.state.execute('SELECT COUNT(*) FROM learning_sources').fetchone()[0],0)
        self.assertEqual(self.state.execute('SELECT COUNT(*) FROM learning_examples').fetchone()[0],0)
        self.assertEqual(self.collect(BASE+2001)['accepted'],2)

    def test_batch_boundary_holds_back_all_assets_at_an_unfinished_time(self):
        self.signal(0)
        self.signal(1)
        self.source.execute("INSERT INTO asset_payout_events VALUES ('GBPUSD',?,92,1,1)",(BASE-1000,))
        self.signal(1,asset='GBPUSD',exit_price=.95)
        before=self.path.read_bytes()
        first=self.collect(BASE+5000,batch_size=2)
        self.assertEqual(first['total_valid'],2)
        self.assertEqual(first['withheld_valid'],1)
        self.assertEqual(first['incomplete_created'],BASE+1800)
        rows=data.load_samples(self.state,max_samples=1,before=first['incomplete_created'])
        self.assertEqual([r['id'] for r in rows],[1])
        second=self.collect(BASE+5001,batch_size=2)
        self.assertEqual(second['withheld_valid'],0)
        self.assertIsNone(second['incomplete_created'])
        rows=data.load_samples(self.state,before=second['incomplete_created'])
        self.assertEqual([r['id'] for r in rows],[1,2,3])
        self.assertEqual([r['y'] for r in rows],[1,1,0])
        self.assertEqual(self.path.read_bytes(),before)

    def test_partial_bootstrap_group_is_excluded_across_restarts(self):
        self.signal(0)
        for asset in ('GBPUSD','USDJPY'):
            self.source.execute("INSERT INTO asset_payout_events VALUES (?, ?,92,1,1)",(asset,BASE-1000))
            self.signal(0,asset=asset)
        self.signal(1)
        a=self.collect(BASE+5000,batch_size=1,bootstrap_rows=3)
        b=self.collect(BASE+5001,batch_size=2,bootstrap_rows=3)
        self.assertEqual(a['excluded'],{'PARTIAL_BOOTSTRAP_GROUP':1})
        self.assertEqual(b['excluded'],a['excluded'])
        self.assertEqual(b['total_valid'],1)
        self.assertEqual([r['id'] for r in data.load_samples(self.state)],[4])

    def test_latest_load_limit_is_chronologically_returned(self):
        for i in range(4):self.signal(i)
        self.collect(BASE+10000)
        self.assertEqual([r['id'] for r in data.load_samples(self.state,2)],[3,4])
        for kwargs in (dict(batch_size=0),dict(batch_size=True),dict(bootstrap_rows=0),dict(now=float('nan'))):
            with self.subTest(kwargs=kwargs),self.assertRaises(ValueError):
                data.collect(self.path,self.state,**{'now':BASE+10000,**kwargs})

    def test_load_limit_never_splits_a_joint_timestamp_across_assets(self):
        data.ensure_schema(self.state)
        for index,(asset,offset) in enumerate((('EURUSD',0),('GBPUSD',0),('USDJPY',0),
                                               ('EURUSD',60),('GBPUSD',60),('EURUSD',120)),start=1):
            created=BASE+offset
            self.state.execute('INSERT INTO learning_examples VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                ('fixture',index,asset,created,created+60,'[1,1,1,1,1,1]',index%2,92,'a'*64,'{}',BASE+1000))
        self.state.commit()
        for limit,expected in ((1,[6]),(2,[6]),(3,[4,5,6]),(4,[4,5,6]),(5,[4,5,6]),(6,[1,2,3,4,5,6])):
            with self.subTest(limit=limit):
                rows=data.load_samples(self.state,limit)
                self.assertEqual([row['id'] for row in rows],expected)
                self.assertLessEqual(len(rows),limit)
                for created in {row['created'] for row in rows}:
                    # Every retained time includes all assets stored at that time.
                    stored=self.state.execute('SELECT COUNT(*) FROM learning_examples WHERE created=?',(created,)).fetchone()[0]
                    self.assertEqual(sum(row['created']==created for row in rows),stored)

    def test_oversized_single_time_group_is_withheld_instead_of_partially_sampled(self):
        data.ensure_schema(self.state)
        self.state.executemany('INSERT INTO learning_examples VALUES (?,?,?,?,?,?,?,?,?,?,?)',
            [('fixture',index,'ASSET'+str(index),BASE,BASE+60,'[1,1,1,1,1,1]',index%2,92,'a'*64,'{}',BASE+1000)
             for index in range(1,151)])
        self.state.commit()
        self.assertEqual(data.load_samples(self.state,100),[])
        self.assertEqual(len(data.load_samples(self.state,150)),150)


if __name__=='__main__':unittest.main()
